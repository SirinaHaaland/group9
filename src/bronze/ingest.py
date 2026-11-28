import hashlib
import logging
import shutil
import time
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import functions as F

from bronze.download import (
    EXPECTED_MONTHS,
    WEATHER_FILE,
    download_missing,
    download_weather,
    get_period,
)
from common import config
from common.config import spark_session
from common.publish import code_version, has_parquet_files, read_json, write_json

logger = logging.getLogger(__name__)


REQUIRED_COLUMNS = [
    "FlightDate",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Origin",
    "Dest",
    "CRSDepTime",
    "DepTime",
    "DepDelay",
    "CRSArrTime",
    "ArrTime",
    "ArrDelay",
    "Cancelled",
    "Diverted",
    "CRSElapsedTime",
    "Distance",
    "CarrierDelay",
    "WeatherDelay",
    "NASDelay",
    "SecurityDelay",
    "LateAircraftDelay",
    "Tail_Number",
    "CancellationCode",
    "TaxiOut",
    "TaxiIn",
    "AirTime",
]

EMBEDDED_MANIFEST = "_manifest.json"
WEATHER_FIELDS = ["tmpf", "dwpf", "sknt", "gust", "vsby", "p01i", "wxcodes", "skyc1", "skyl1"]
WEATHER_COLUMNS = ["station", "valid", *WEATHER_FIELDS]
DATASETS = {
    "flights": {"label": "bts_flights", "required": REQUIRED_COLUMNS},
    "weather": {"label": "iem_asos_weather", "required": WEATHER_COLUMNS},
}
BRONZE_FORMAT = 2
CORRUPT_COLUMN = "_corrupt_record"


def schema_hash(columns):
    return hashlib.sha256("|".join(columns).encode()).hexdigest()[:16]


def validate_columns(columns, source_name, required):
    missing = [c for c in required if c not in columns]

    if missing:
        raise ValueError(f"{source_name} is missing columns: {missing}")


def file_checksum(path):
    sha256 = hashlib.sha256()

    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def count_nonempty_lines(path, header=True):
    with path.open("rb") as f:
        lines = sum(1 for line in f if line.strip())
    return lines - 1 if header and lines else lines


def verify_monthly_delivery(source_files, year, allow_partial=False):
    by_month = {}
    unexpected = []

    for path in source_files:
        file_year, month = get_period(path.name)

        if file_year != year:
            unexpected.append(path.name)
            continue

        by_month.setdefault(month, []).append(path.name)

    # Partial years must contain every month through the latest received month.
    if allow_partial and by_month:
        expected_months = set(range(1, max(by_month) + 1))
    else:
        expected_months = EXPECTED_MONTHS

    missing = sorted(expected_months - set(by_month))

    duplicates = {
        str(month): filenames for month, filenames in by_month.items() if len(filenames) > 1
    }

    if missing or duplicates or unexpected:
        status = "INCOMPLETE"
    elif expected_months == EXPECTED_MONTHS:
        status = "COMPLETE"
    else:
        status = "PARTIAL"

    receipt = {
        "year": year,
        "expected_months": sorted(expected_months),
        "expected_count": len(expected_months),
        "received_months": sorted(by_month),
        "received_count": len(by_month),
        "missing_months": missing,
        "duplicate_months": duplicates,
        "unexpected_files": unexpected,
        "status": status,
    }

    return receipt


def find_csv_files(source_dir, years=None, optional_years=()):
    found = {}

    for folder in sorted(source_dir.iterdir()):
        if not (folder.is_dir() and folder.name.isdigit()):
            continue

        year = int(folder.name)

        if years and year not in years:
            continue

        files = sorted(folder.glob("On_Time_Reporting_Carrier_*.csv"))

        if files:
            found[year] = files

    missing_years = set(years or []) - set(found) - set(optional_years)

    if missing_years:
        raise FileNotFoundError(
            f"No source files for years {sorted(missing_years)} in {source_dir}"
        )

    if not found:
        raise FileNotFoundError(f"No BTS CSV files in {source_dir}/<year>/")

    return found


def has_bronze_files(output):
    return (output / EMBEDDED_MANIFEST).is_file() and has_parquet_files(output)


def manifests_match(previous, embedded):
    fields = ("run_id", "checksum_sha256", "version", "bronze_format")

    return bool(
        previous
        and embedded
        and previous.get("status") == "SUCCESS"
        and embedded.get("status") == "SUCCESS"
        and all(
            previous.get(field) is not None and previous[field] == embedded.get(field)
            for field in fields
        )
    )


def source_unchanged(source_file, manifest_path, output):
    # Skip hashing when the source size and modification time are unchanged.
    if config.verify_checksums():
        return False

    previous = read_json(manifest_path)
    embedded = read_json(output / EMBEDDED_MANIFEST)
    stat = source_file.stat()

    return bool(
        manifests_match(previous, embedded)
        and previous.get("source_size_bytes") == stat.st_size
        and previous.get("source_mtime_ns") == stat.st_mtime_ns
        and previous.get("bronze_format") == BRONZE_FORMAT
        and has_bronze_files(output)
    )


def ingestion_state(manifest_path, output, checksum):
    previous = read_json(manifest_path)
    embedded = read_json(output / EMBEDDED_MANIFEST)

    if (
        manifests_match(previous, embedded)
        and previous.get("checksum_sha256") == checksum
        and previous.get("bronze_format") == BRONZE_FORMAT
        and has_bronze_files(output)
    ):
        return "skip", previous

    # Recover when data was published but the external manifest was not updated.
    if (
        embedded
        and embedded.get("status") == "SUCCESS"
        and embedded.get("checksum_sha256") == checksum
        and embedded.get("bronze_format") == BRONZE_FORMAT
        and has_bronze_files(output)
    ):
        return "recover", embedded

    if previous and embedded and not manifests_match(previous, embedded):
        raise RuntimeError(
            f"Conflicting Bronze manifests for {output}. Manual inspection required."
        )

    return "ingest", previous


def store_bronze(df, output, manifest_path, metadata, previous, bronze_dir, source_rows=None):
    revised = bool(previous) and previous.get("checksum_sha256") != metadata["checksum_sha256"]
    previous = previous or {}
    old_version = previous.get("version", 1)
    superseded = list(previous.get("superseded", []))

    staging = bronze_dir / "_staging" / metadata["run_id"]
    # Write to a new staging directory before publishing.
    df.write.mode("errorifexists").parquet(str(staging))

    staged = df.sparkSession.read.parquet(str(staging))
    row_count = staged.count()

    if source_rows is not None and row_count != source_rows:
        shutil.rmtree(staging)
        raise ValueError(
            f"{metadata['source_file']}: row count mismatch: "
            f"{source_rows:,} expected, {row_count:,} read"
        )

    corrupt_records = (
        staged.filter(F.col(CORRUPT_COLUMN).isNotNull()).count()
        if CORRUPT_COLUMN in staged.columns
        else 0
    )

    archive = (
        bronze_dir
        / "superseded"
        / output.relative_to(bronze_dir)
        / f"v{old_version}_{str(previous.get('run_id'))[:8]}"
    )
    archived = str(archive.relative_to(bronze_dir)) if revised and archive.exists() else None

    if output.exists():
        embedded = read_json(output / EMBEDDED_MANIFEST)
        is_previous_version = revised and (
            embedded is None or embedded.get("run_id") == previous.get("run_id")
        )

        if is_previous_version and not archive.exists():
            archive.parent.mkdir(parents=True, exist_ok=True)
            output.replace(archive)
            archived = str(archive.relative_to(bronze_dir))
        else:
            logger.warning(f"Replacing Bronze output (unfinished or older format): {output}")
            shutil.rmtree(output)

    if revised:
        superseded.append(
            {
                "version": old_version,
                "checksum_sha256": previous.get("checksum_sha256"),
                "run_id": previous.get("run_id"),
                "row_count": previous.get("row_count"),
                "ingestion_time_utc": previous.get("ingestion_time_utc"),
                "path": archived,
            }
        )

    metadata = {
        **metadata,
        "version": old_version + 1 if revised else old_version,
        "row_count": row_count,
        "bronze_format": BRONZE_FORMAT,
        "source_data_lines": source_rows,
        "corrupt_records": corrupt_records,
        "bronze_path": str(output.relative_to(bronze_dir)),
        "superseded": superseded,
        "status": "SUCCESS",
    }

    # Publish the data with its manifest before updating the external manifest.
    write_json(staging / EMBEDDED_MANIFEST, metadata)
    output.parent.mkdir(parents=True, exist_ok=True)
    staging.replace(output)
    write_json(manifest_path, metadata)

    return metadata, "revised" if revised else "ingested"


def read_source_csv(spark, source_file, required_columns):
    source_columns = (
        spark.read.option("header", "true").option("inferSchema", "false").csv(str(source_file))
    ).columns
    validate_columns(source_columns, source_file.name, required_columns)

    df = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", CORRUPT_COLUMN)
        .schema(", ".join(f"`{c}` string" for c in [*source_columns, CORRUPT_COLUMN]))
        .csv(str(source_file))
    )
    return df, source_columns


def ingest_file(spark, source_file, bronze_dir, metadata_dir, dataset="flights"):
    year, month = get_period(source_file.name)

    output_path = bronze_dir / dataset / f"period={year}-{month:02d}"

    manifest_path = metadata_dir / f"{dataset}_{year}_{month:02d}.json"

    if source_unchanged(source_file, manifest_path, output_path):
        logger.debug(f"Skipped {source_file.name}: unchanged size and mtime")
        return "skipped"

    checksum = file_checksum(source_file)
    state, previous = ingestion_state(manifest_path, output_path, checksum)

    if state == "skip":
        stat = source_file.stat()
        write_json(
            manifest_path,
            {
                **previous,
                "source_size_bytes": stat.st_size,
                "source_mtime_ns": stat.st_mtime_ns,
            },
        )
        logger.debug(f"Skipped {source_file.name}: already ingested")
        return "skipped"

    if state == "recover":
        write_json(manifest_path, previous)
        logger.warning(f"Bronze {year}-{month:02d} {dataset}: manifest recovered")
        return "recovered"

    run_id = str(uuid.uuid4())
    ingestion_time = datetime.now(UTC).isoformat()

    df, source_columns = read_source_csv(spark, source_file, DATASETS[dataset]["required"])

    bronze_df = (
        df.withColumn("_source_file", F.lit(source_file.name))
        .withColumn("_ingestion_time", F.lit(ingestion_time))
        .withColumn("_run_id", F.lit(run_id))
    )

    metadata = {
        "dataset": DATASETS[dataset]["label"],
        "source_file": source_file.name,
        "source_path": str(source_file.resolve()),
        "source_size_bytes": source_file.stat().st_size,
        "source_mtime_ns": source_file.stat().st_mtime_ns,
        "checksum_sha256": checksum,
        "year": year,
        "month": month,
        "ingestion_time_utc": ingestion_time,
        "run_id": run_id,
        "source_column_count": len(source_columns),
        "schema_hash": schema_hash(source_columns),
        "code_version": code_version(),
    }

    metadata, result = store_bronze(
        bronze_df,
        output_path,
        manifest_path,
        metadata,
        previous,
        bronze_dir,
        source_rows=count_nonempty_lines(source_file),
    )

    if metadata["corrupt_records"]:
        logger.warning(
            f"{source_file.name}: {metadata['corrupt_records']} malformed lines "
            f"(kept in Bronze column {CORRUPT_COLUMN})"
        )

    logger.info(
        f"Bronze {year}-{month:02d} {dataset}: {metadata['row_count']:,} rows, "
        f"version {metadata['version']}, {result}"
    )
    return result


def ingest_airports(spark, source_dir, bronze_dir):
    source = source_dir / "openflights_airports.dat"
    output = bronze_dir / "airports"
    manifest = bronze_dir / "manifests" / "airports.json"

    if not source.exists():
        raise FileNotFoundError(f"Airport file not found: {source}")

    checksum = file_checksum(source)
    state, previous = ingestion_state(manifest, output, checksum)

    if state == "skip":
        logger.debug("Skipped airports: already ingested")
        return "skipped"

    if state == "recover":
        write_json(manifest, previous)
        logger.warning("Bronze airports: manifest recovered")
        return "recovered"

    columns = [
        "AirportID",
        "Name",
        "City",
        "Country",
        "IATA",
        "ICAO",
        "Latitude",
        "Longitude",
        "Altitude",
        "Timezone",
        "DST",
        "TzDatabaseTimezone",
        "Type",
        "Source",
    ]

    df = spark.read.option("header", "false").option("mode", "FAILFAST").csv(str(source))

    if len(df.columns) != len(columns):
        raise ValueError(f"Expected {len(columns)} airport columns, found {len(df.columns)}")

    df = df.toDF(*columns)

    run_id = str(uuid.uuid4())
    ingestion_time = datetime.now(UTC).isoformat()

    bronze_df = (
        df.withColumn("_source_file", F.lit(source.name))
        .withColumn("_ingestion_time", F.lit(ingestion_time))
        .withColumn("_run_id", F.lit(run_id))
    )

    metadata = {
        "dataset": "openflights_airports",
        "source_file": source.name,
        "checksum_sha256": checksum,
        "ingestion_time_utc": ingestion_time,
        "run_id": run_id,
        "source_column_count": len(columns),
        "code_version": code_version(),
    }

    metadata, result = store_bronze(
        bronze_df,
        output,
        manifest,
        metadata,
        previous,
        bronze_dir,
        source_rows=count_nonempty_lines(source, header=False),
    )

    logger.info(
        f"Bronze airports: {metadata['row_count']:,} rows, version {metadata['version']}, {result}"
    )
    return result


def fetch_missing_weather(spark, source_dir, bronze_dir, year, months, airport_lookup):
    folder = source_dir / "weather" / str(year)
    missing = [
        month
        for month in months
        if not (folder / WEATHER_FILE.format(year=year, month=month)).exists()
    ]

    if not missing:
        return

    lookup = airport_lookup(spark, spark.read.parquet(str(bronze_dir / "airports")))
    station_of = {
        row["iata"]: row["weather_station"]
        for row in lookup.select("iata", "weather_station").collect()
    }

    for month in missing:
        flights = spark.read.parquet(str(bronze_dir / "flights" / f"period={year}-{month:02d}"))
        codes = flights.select("Origin").union(flights.select("Dest"))
        airports = {row[0].strip().upper() for row in codes.distinct().collect() if row[0]}
        unknown = sorted(
            code
            for code in airports
            if len(code) == 3 and code.isascii() and code.isalnum() and code not in station_of
        )
        if unknown:
            raise RuntimeError(
                f"{year}-{month:02d}: Missing airport references: {unknown}. "
                "Update config/reference/airport_overrides.csv and rerun."
            )
        stations = sorted({station_of[code] for code in airports if station_of.get(code)})

        target = folder / WEATHER_FILE.format(year=year, month=month)
        logger.info(
            f"Weather {year}-{month:02d}: {len(stations)} stations for {len(airports)} airports"
        )
        download_weather(target, year, month, stations)


def ingest_year(spark, files, receipt, source_dir, bronze_dir, airport_lookup):
    year = receipt["year"]
    metadata_dir = bronze_dir / "manifests"
    changed_months = {"ingested": [], "revised": [], "recovered": []}
    flight_files, weather_files = Counter(), Counter()

    for source_file in files:
        result = ingest_file(spark, source_file, bronze_dir, metadata_dir)
        flight_files[result] += 1
        if result in changed_months:
            changed_months[result].append(get_period(source_file.name)[1])

    months = receipt["received_months"]
    manifests = [read_json(metadata_dir / f"flights_{year}_{month:02d}.json") for month in months]
    receipt["source_records"] = sum(manifest["row_count"] for manifest in manifests)
    receipt["ingested_months"] = sorted(changed_months["ingested"])
    receipt["revised_months"] = sorted(changed_months["revised"])
    receipt["recovered_months"] = sorted(changed_months["recovered"])
    receipt["corrupt_records"] = sum(manifest.get("corrupt_records") or 0 for manifest in manifests)

    if airport_lookup:
        fetch_missing_weather(spark, source_dir, bronze_dir, year, months, airport_lookup)

    weather_months = []
    weather_revised = []

    for source_file in sorted((source_dir / "weather" / str(year)).glob("weather_*.csv")):
        month = get_period(source_file.name)[1]
        if month in months:
            result = ingest_file(spark, source_file, bronze_dir, metadata_dir, dataset="weather")
            weather_files[result] += 1
            weather_months.append(month)

            if result == "revised":
                weather_revised.append(month)

            manifest = read_json(metadata_dir / f"weather_{year}_{month:02d}.json")
            receipt["corrupt_records"] += manifest.get("corrupt_records") or 0

    receipt["weather_months"] = sorted(weather_months)
    receipt["weather_revised_months"] = sorted(weather_revised)
    receipt["weather_missing_months"] = sorted(set(months) - set(weather_months))

    schema_versions = {}
    for manifest in manifests:
        key = manifest.get("schema_hash", "not recorded")
        schema_versions.setdefault(key, []).append(manifest["month"])
    receipt["schema_versions"] = schema_versions
    if len(schema_versions) > 1:
        logger.warning(f"{year}: source schema changed between months: {schema_versions}")

    receipt["code_version"] = code_version()
    write_json(metadata_dir / f"delivery_{year}.json", receipt)

    flights_summary = ", ".join(f"{n} {result}" for result, n in sorted(flight_files.items()))
    weather_summary = ", ".join(f"{n} {result}" for result, n in sorted(weather_files.items()))
    logger.info(
        f"Bronze {year}: {receipt['status']}, {receipt['source_records']:,} records, "
        f"flight files: {flights_summary}. Weather files: {weather_summary or 'none'}"
    )


def run(source_dir=None, data_dir=None, years=None, partial_years=None, airport_lookup=None):
    source_dir = Path(source_dir or config.raw_dir())
    bronze_dir = Path(data_dir or config.data_dir()) / "bronze"
    start_time = time.time()

    if years:
        if airport_lookup is None:
            raise ValueError("Weather download requires airport_lookup")
        download_missing(source_dir, years)

    partial = set(partial_years) if partial_years is not None else {datetime.now(UTC).year}
    sources = find_csv_files(source_dir, years, optional_years=partial)

    receipts = {}
    for year, files in sources.items():
        receipt = verify_monthly_delivery(files, year, allow_partial=(year in partial))
        receipt["checked_utc"] = datetime.now(UTC).isoformat()
        receipts[year] = receipt

        if receipt["status"] == "INCOMPLETE":
            write_json(bronze_dir / "manifests" / f"delivery_{year}.json", receipt)
            raise RuntimeError(
                f"Incomplete delivery for {year}: "
                f"missing={receipt['missing_months']}, "
                f"duplicates={receipt['duplicate_months']}, "
                f"unexpected={receipt['unexpected_files']}"
            )

    shutil.rmtree(bronze_dir / "_staging", ignore_errors=True)
    spark = spark_session("DAT535-Bronze-Ingestion")

    try:
        ingest_airports(spark, source_dir, bronze_dir)
        for year, files in sources.items():
            ingest_year(
                spark,
                files,
                receipts[year],
                source_dir,
                bronze_dir,
                airport_lookup if years else None,
            )
    finally:
        spark.stop()

    return {
        "status": "success",
        "receipts": receipts,
        "elapsed_time": time.time() - start_time,
    }
