import logging
import shutil
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import functions as F

from common import config
from common.config import spark_session
from common.publish import (
    code_version,
    current_run,
    fingerprint,
    has_parquet_files,
    link_tree,
    prune_runs,
    publish_run,
    published_manifest,
    read_json,
    write_json,
)
from silver import quality
from silver.airports import (
    add_airport_overrides,
    add_airports,
    add_distance_check,
    prepare_airports,
)
from silver.flights import (
    FLIGHT_COLUMNS,
    FLIGHT_KEY,
    REJECT_REASONS,
    add_utc_times,
    drop_duplicates,
    duplicate_keys,
    prepare_flights,
    source_period,
)
from silver.quality import (
    FLIGHT_TOTALS,
    WRITTEN_METRICS,
    bronze_null_counts,
    check_quality,
    enrichment_details,
    quality_warnings,
    save_history,
    silver_metrics,
)
from silver.weather import (
    add_weather,
    hourly_weather,
    observation_quality,
    parse_observations,
)

logger = logging.getLogger(__name__)


def bronze_periods(bronze, dataset="flights"):
    periods = {}

    for path in sorted((bronze / "manifests").glob(f"{dataset}_*.json")):
        manifest = read_json(path)
        if manifest.get("status") != "SUCCESS":
            continue
        period = f"{manifest['year']}-{manifest['month']:02d}"
        if not has_parquet_files(bronze / dataset / f"period={period}"):
            raise RuntimeError(f"Bronze manifest without data: {path.name}")
        periods[period] = manifest

    if not periods and dataset == "flights":
        raise RuntimeError(f"No ingested flights in {bronze}")

    return periods


def partition_dir(run_dir, period, table="flights"):
    year, month = period.split("-")
    return Path(run_dir) / table / f"year={int(year)}" / f"month={int(month)}"


def plan_partitions(manifests, previous, previous_run, weather_manifests=None):
    process, reuse = [], []

    # Reuse a month only when its inputs match and its data is present.
    for period, manifest in manifests.items():
        old = (previous or {}).get(period)
        weather = (weather_manifests or {}).get(period, {}).get("checksum_sha256")

        unchanged = (
            previous_run is not None
            and old is not None
            and old["source_checksum"] == manifest["checksum_sha256"]
            and old.get("weather_checksum") == weather
            and has_parquet_files(partition_dir(previous_run, period))
            and (
                weather is None or has_parquet_files(partition_dir(previous_run, period, "weather"))
            )
        )

        if unchanged:
            reuse.append(period)
        else:
            process.append(period)

    return process, reuse


def silver_fingerprint(bronze):
    silver_dir = Path(__file__).resolve().parent
    airport_manifest = read_json(bronze / "manifests" / "airports.json") or {}

    return fingerprint(
        *sorted(silver_dir.glob("*.py")),
        config.AIRPORT_OVERRIDES,
        config.WEATHER_STATIONS,
        airport_manifest.get("checksum_sha256"),
        quality.QUALITY_LIMITS,
        quality.MIN_PERIOD_ROWS_PCT_OF_MEDIAN,
        config.LIMITS_FILE,
    )


class StepTimer:
    def __init__(self):
        self.seconds = {}
        self._last = time.perf_counter()

    def done(self, step):
        now = time.perf_counter()
        self.seconds[step] = self.seconds.get(step, 0.0) + now - self._last
        self._last = now


def by_period(rows, key="_source_period"):
    return {row[key]: row.asDict() for row in rows}


def repartition_flights(flights, periods, cores):
    if len(periods) >= cores:
        return flights.repartitionByRange(len(periods), "_source_file")

    # Split small batches by airline so one month can use multiple cores.
    return flights.repartitionByRange(
        min(cores, 4 * len(periods)), "_source_file", "Reporting_Airline"
    )


def read_bronze(spark, bronze, dataset, periods):
    return (
        spark.read.option("basePath", str(bronze / dataset))
        .option("mergeSchema", "true")
        .parquet(*[str(bronze / dataset / f"period={p}") for p in periods])
    )


def write_weather(spark, bronze, work_dir, periods, airport_lookup):
    if not periods:
        return None, {}

    observations = parse_observations(read_bronze(spark, bronze, "weather", periods))
    quality_counts = observation_quality(observations, airport_lookup)

    (
        hourly_weather(observations, airport_lookup)
        .write.mode("errorifexists")
        .parquet(str(work_dir / "weather_hourly"))
    )
    hourly = spark.read.parquet(str(work_dir / "weather_hourly"))

    months = [int(p[:4]) * 100 + int(p[5:]) for p in periods]
    stored = (
        hourly.withColumn("year", F.year("weather_hour"))
        .withColumn("month", F.month("weather_hour"))
        .filter((F.col("year") * 100 + F.col("month")).isin(months))
    )
    (
        stored.repartition("year", "month")
        .sortWithinPartitions("iata", "weather_hour")
        .write.mode("errorifexists")
        .partitionBy("year", "month")
        .parquet(str(work_dir / "weather"))
    )

    stored_counts = (
        spark.read.parquet(str(work_dir / "weather"))
        .groupBy("year", "month")
        .agg(
            F.count("*").alias("airport_hours"),
            F.sum("hours_from_observation").alias("borrowed_hours"),
            F.sum("removed_outliers").alias("removed_outliers"),
            F.countDistinct("iata").alias("airports"),
        )
        .collect()
    )

    for row in stored_counts:
        period = f"{row['year']}-{row['month']:02d}"
        quality_counts.setdefault(period, {}).update(
            airport_hours=row["airport_hours"],
            borrowed_hours=row["borrowed_hours"],
            removed_outliers=row["removed_outliers"],
            airports=row["airports"],
        )

    return hourly, quality_counts


def write_cleaned(spark, bronze_flights, work_dir, periods, silver_run_id, airport_lookup, hourly):
    processed_at = datetime.now(UTC).isoformat()
    cores = spark.sparkContext.defaultParallelism

    distributed = repartition_flights(bronze_flights, periods, cores)
    unique_flights = drop_duplicates(distributed)
    prepared = prepare_flights(unique_flights)

    with_airports = add_airports(prepared, airport_lookup)
    with_distance_check = add_distance_check(with_airports)
    with_utc_times = add_utc_times(with_distance_check)
    with_weather = add_weather(with_utc_times, hourly)

    # Write valid and rejected rows together before separating their output partitions.
    (
        with_weather.withColumn("_processed_at", F.lit(processed_at))
        .withColumn("_silver_run_id", F.lit(silver_run_id))
        .withColumnRenamed("is_valid", "valid")
        .sortWithinPartitions("valid", "year", "month", "airline")
        .write.mode("errorifexists")
        .partitionBy("valid", "year", "month")
        .parquet(str(work_dir / "all"))
    )

    valid_dir = work_dir / "all" / "valid=true"
    invalid_dir = work_dir / "all" / "valid=false"

    if not valid_dir.is_dir():
        raise RuntimeError(f"No valid flights in {periods}")
    valid_dir.replace(work_dir / "flights")

    rejected_columns = [c for c in prepared.columns if c != "is_valid"]
    rejected_columns += ["_processed_at", "_silver_run_id"]

    if invalid_dir.is_dir():
        invalid_rows = spark.read.parquet(str(invalid_dir))
    else:
        invalid_rows = (
            prepared.withColumn("_processed_at", F.lit(processed_at))
            .withColumn("_silver_run_id", F.lit(silver_run_id))
            .limit(0)
        )

    (
        invalid_rows.select(*rejected_columns)
        .withColumn("_source_period", source_period())
        .coalesce(1)
        .write.mode("errorifexists")
        .parquet(str(work_dir / "rejected"))
    )

    return (
        spark.read.parquet(str(work_dir / "flights")),
        spark.read.parquet(str(work_dir / "rejected")),
    )


def process_periods(
    spark,
    bronze,
    work_dir,
    periods,
    manifests,
    weather_manifests,
    silver_run_id,
    airport_lookup,
    timer,
):
    bronze_flights = read_bronze(spark, bronze, "flights", periods)

    bronze_counts = by_period(
        bronze_flights.groupBy(source_period().alias("_source_period"))
        .agg(
            F.count("*").alias("rows"),
            F.countDistinct(F.struct(*FLIGHT_COLUMNS, "_source_file")).alias("distinct_rows"),
            *bronze_null_counts(),
        )
        .collect()
    )
    timer.done("bronze_profile")

    weather_periods = [p for p in periods if p in weather_manifests]
    hourly, weather_counts = write_weather(spark, bronze, work_dir, weather_periods, airport_lookup)
    timer.done("weather")

    flights, rejected = write_cleaned(
        spark, bronze_flights, work_dir, periods, silver_run_id, airport_lookup, hourly
    )
    timer.done("clean_enrich_write")

    rejected = rejected.cache()
    rejected_counts = {}
    for row in rejected.groupBy("_source_period").count().collect():
        rejected_counts[row["_source_period"]] = row["count"]

    reasons = (
        rejected.select("_source_period", F.explode("reject_reason").alias("reason"))
        .groupBy("_source_period", "reason")
        .count()
        .collect()
    )
    timer.done("rejected")

    # Check identity conflicts across both accepted and rejected records.
    keys = flights.select(
        F.format_string("%d-%02d", "year", "month").alias("_source_period"), *FLIGHT_KEY
    ).unionByName(rejected.select("_source_period", *FLIGHT_KEY))

    conflicts = {}
    for row in duplicate_keys(keys, "_source_period").collect():
        conflicts[row["_source_period"]] = row["extra_rows"]
    rejected.unpersist()
    timer.done("identity_check")

    silver_counts = silver_metrics(flights)
    enrichment = enrichment_details(flights)
    timer.done("read_back_metrics")

    entries = {}

    for period in periods:
        if period not in bronze_counts:
            raise RuntimeError(f"{period}: no Bronze rows")
        before = bronze_counts[period]
        source_rows = before["rows"]

        after = silver_counts.get(period)
        if after is None:
            after = dict.fromkeys([*WRITTEN_METRICS, *FLIGHT_TOTALS], 0)
        accepted = after["enriched_records"]
        rejected_rows = rejected_counts.get(period, 0)

        entries[period] = {
            "source_run": silver_run_id,
            "source_checksum": manifests[period]["checksum_sha256"],
            "bronze_version": manifests[period].get("version", 1),
            "weather_checksum": weather_manifests.get(period, {}).get("checksum_sha256"),
            "weather": weather_counts.get(period, {}),
            "source_records": source_rows,
            "duplicates_removed": duplicates_removed(
                period, source_rows, accepted, rejected_rows, source_rows - before["distinct_rows"]
            ),
            "identity_conflicts": conflicts.get(period, 0),
            "accepted_records": accepted,
            "rejected_records": rejected_rows,
            "rejection_reasons": {
                **dict.fromkeys(REJECT_REASONS, 0),
                **{r["reason"]: r["count"] for r in reasons if r["_source_period"] == period},
            },
            "metrics": {name: after[name] for name in WRITTEN_METRICS},
            "enrichment_details": enrichment.get(period, []),
            "flight_totals": {name: after[name] for name in FLIGHT_TOTALS},
            "column_counts": {
                "bronze": {k: v for k, v in before.items() if "__" in k},
                "silver": {k: v for k, v in after.items() if "__" in k},
            },
        }

    return entries


def duplicates_removed(period, source_rows, accepted, rejected, duplicates):
    # Every Bronze row must be accepted, rejected or one of the counted exact duplicates.
    unexplained = source_rows - accepted - rejected - duplicates
    if unexplained < 0:
        raise RuntimeError(
            f"{period}: {accepted + rejected:,} rows written from {source_rows:,} Bronze rows "
            f"with {duplicates:,} duplicates. Unexpected extra rows."
        )
    if unexplained > 0:
        raise RuntimeError(
            f"{period}: {unexplained:,} Bronze rows are not accounted for "
            f"({source_rows:,} read, {accepted:,} accepted, {rejected:,} rejected, "
            f"{duplicates:,} duplicates)"
        )
    return duplicates


def move_partitions(work_dir, run_dir, batch):
    for period in batch:
        for table in ("flights", "weather"):
            written = partition_dir(work_dir, period, table)
            if written.is_dir():
                target = partition_dir(run_dir, period, table)
                target.parent.mkdir(parents=True, exist_ok=True)
                written.replace(target)


def union_all(tables):
    result = tables[0]
    for table in tables[1:]:
        result = result.unionByName(table)
    return result


def run(data_dir=None):
    quality.require_limits()
    data_dir = Path(data_dir or config.data_dir())
    bronze = data_dir / "bronze"
    silver = data_dir / "silver"
    start_time = time.time()

    manifests = bronze_periods(bronze)
    weather_manifests = bronze_periods(bronze, "weather")
    code_fingerprint = silver_fingerprint(bronze)

    previous = None if config.full_refresh() else published_manifest(silver, "quality_report.json")
    reusable = bool(previous) and previous.get("fingerprint") == code_fingerprint
    previous_parts = previous.get("partitions", {}) if reusable else {}
    previous_run = current_run(silver) if reusable else None
    if previous_run is not None and not all(
        has_parquet_files(previous_run / table) for table in ("airports", "rejected")
    ):
        logger.warning("Incomplete Silver run: rebuilding all periods")
        previous_parts = {}
        previous_run = None

    to_process, to_reuse = plan_partitions(
        manifests, previous_parts, previous_run, weather_manifests
    )

    if not to_process and set(to_reuse) == set(previous_parts):
        logger.info(f"Silver is up to date (run {previous_run.name}, {len(to_reuse)} months).")
        return {
            "status": "success",
            "up_to_date": True,
            "report": previous,
            "elapsed_time": time.time() - start_time,
        }

    logger.info(f"Silver: {len(to_process)} months to process, {len(to_reuse)} reused")

    silver_run_id = str(uuid.uuid4())
    run_dir = silver / "runs" / silver_run_id

    timer = StepTimer()
    spark = spark_session(
        "DAT535-Silver",
        **{
            "spark.sql.session.timeZone": "UTC",
            "spark.sql.constraintPropagation.enabled": "false",
        },
    )

    try:
        timer.done("spark_start")
        airport_lookup = add_airport_overrides(
            spark, prepare_airports(spark.read.parquet(str(bronze / "airports")))
        )
        timer.done("airports")

        partitions = {}
        rejected_tables = []

        size = config.batch_months()
        batches = [to_process[i : i + size] for i in range(0, len(to_process), size)]

        for number, batch in enumerate(batches, start=1):
            logger.info(f"Batch {number}/{len(batches)}: {batch[0]} to {batch[-1]}")
            work_dir = run_dir / "_work" / str(number)

            partitions.update(
                process_periods(
                    spark,
                    bronze,
                    work_dir,
                    batch,
                    manifests,
                    weather_manifests,
                    silver_run_id,
                    airport_lookup,
                    timer,
                )
            )

            move_partitions(work_dir, run_dir, batch)
            rejected_tables.append(spark.read.parquet(str(work_dir / "rejected")))

        # Reuse unchanged partitions.
        for period in to_reuse:
            for table in ("flights", "weather"):
                if partition_dir(previous_run, period, table).is_dir():
                    link_tree(
                        partition_dir(previous_run, period, table),
                        partition_dir(run_dir, period, table),
                    )
            partitions[period] = previous_parts[period]

        if to_reuse and (previous_run / "rejected").is_dir():
            rejected_tables.append(
                spark.read.parquet(str(previous_run / "rejected")).filter(
                    F.col("_source_period").isin(to_reuse)
                )
            )

        if rejected_tables:
            (
                union_all(rejected_tables)
                .coalesce(1)
                .write.mode("errorifexists")
                .parquet(str(run_dir / "rejected"))
            )
        shutil.rmtree(run_dir / "_work", ignore_errors=True)

        airport_lookup.write.mode("errorifexists").parquet(str(run_dir / "airports"))
        timer.done("reuse_and_finish")

        partitions = dict(sorted(partitions.items()))
        totals, gate = check_quality(partitions, to_process, to_reuse)

        report = {
            "silver_run_id": silver_run_id,
            "code_version": code_version(),
            "fingerprint": code_fingerprint,
            "created_utc": datetime.now(UTC).isoformat(),
            "processed_periods": sorted(to_process),
            "reused_periods": sorted(to_reuse),
            "step_seconds": {step: round(seconds, 1) for step, seconds in timer.seconds.items()},
            **totals,
            "quality_gate": gate,
            "quality_warnings": quality_warnings(partitions, to_process),
            "partitions": partitions,
        }

        write_json(run_dir / "quality_report.json", report)
        save_history(silver / "quality_history.jsonl", report)

        logger.info(
            f"Silver: {report['source_records']:,} source rows = "
            f"{report['accepted_records']:,} accepted + {report['rejected_records']:,} rejected + "
            f"{report['duplicates_removed']:,} duplicates removed"
        )
        logger.info(f"Silver quality gate: {gate['status']}")
        for failure in gate["failures"]:
            logger.error(f"Silver quality gate failure: {failure}")
        for warning in report["quality_warnings"]:
            logger.warning(f"Silver quality warning: {warning}")

        if gate["status"] != "PASS":
            for period, part in partitions.items():
                for detail in part.get("enrichment_details", []):
                    if detail["unmatched"]:
                        logger.error(
                            f"{period}: unknown airport {detail['airport']} "
                            f"({detail['role']}), {detail['unmatched']} flights affected"
                        )
            raise RuntimeError(
                f"Silver quality gate failed: {gate['failures']} "
                f"(run {silver_run_id} not published)"
            )

        publish_run(
            silver,
            silver_run_id,
            "quality_report.json",
            code_version=report["code_version"],
            accepted_records=report["accepted_records"],
        )

        used_by_gold = {
            (read_json(manifest) or {}).get("silver_run_id")
            for manifest in (data_dir / "gold" / "runs").glob("*/manifest.json")
        }
        prune_runs(silver, config.keep_runs(), protect=used_by_gold)

        logger.info(f"Silver run published: {silver_run_id}")

    finally:
        spark.stop()

    return {
        "status": "success",
        "up_to_date": False,
        "report": report,
        "elapsed_time": time.time() - start_time,
    }
