import csv
import json

import pytest

from bronze import download, ingest


def create_flight_csv(path, extra=None, drop=()):
    extra = extra or {}
    columns = [c for c in ingest.REQUIRED_COLUMNS if c not in drop] + list(extra)

    rows = [
        {
            "FlightDate": "2025-01-01",
            "Reporting_Airline": "AA",
            "Origin": "JFK",
            "Dest": "LAX",
            "DepDelay": "-3",
            "Cancelled": "0",
        },
        {
            "FlightDate": "2025-01-02",
            "Reporting_Airline": "UA",
            "Origin": "SFO",
            "Dest": "ORD",
            "DepDelay": "",
            "Cancelled": "1",
        },
    ]

    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns, restval="", extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({**row, **extra})


def create_airport_file(path):
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "1",
                "John F Kennedy International Airport",
                "New York",
                "United States",
                "JFK",
                "KJFK",
                "40.64",
                "-73.78",
                "13",
                "-5",
                "A",
                "America/New_York",
                "airport",
                "OurAirports",
            ]
        )
        writer.writerow(
            [
                "2",
                "Los Angeles International Airport",
                "Los Angeles",
                "United States",
                "LAX",
                "KLAX",
                "33.94",
                "-118.40",
                "125",
                "-8",
                "A",
                "America/Los_Angeles",
                "airport",
                "OurAirports",
            ]
        )


def ingest_flights(spark, source, tmp_path):
    bronze = tmp_path / "data" / "bronze"
    return ingest.ingest_file(spark, source, bronze, bronze / "manifests")


@pytest.mark.parametrize(
    "filename,expected",
    [
        ("flights_2025_1.csv", (2025, 1)),
        ("flights_2025_12.csv", (2025, 12)),
        ("flights_2024_6.csv", (2024, 6)),
    ],
)
def test_get_period_valid(filename, expected):
    assert ingest.get_period(filename) == expected


@pytest.mark.parametrize(
    "filename",
    [
        "flights.csv",
        "flights_2025_13.csv",
        "flights_2025_0.csv",
        "openflights_airports.csv",
    ],
)
def test_get_period_invalid(filename):
    with pytest.raises(ValueError):
        ingest.get_period(filename)


def test_flight_ingestion(spark, tmp_path):
    source = tmp_path / "flights_2025_1.csv"
    create_flight_csv(source)

    ingest_flights(spark, source, tmp_path)

    output = tmp_path / "data" / "bronze" / "flights" / "period=2025-01"
    manifest = tmp_path / "data" / "bronze" / "manifests" / "flights_2025_01.json"

    assert output.is_dir()
    assert manifest.is_file()

    df = spark.read.parquet(str(output))

    assert df.count() == 2
    # Source columns + 3 lineage columns + the column for malformed lines.
    assert len(df.columns) == len(ingest.REQUIRED_COLUMNS) + 4

    assert dict(df.dtypes)["DepDelay"] == "string"

    rows = df.select("DepDelay", "Cancelled").collect()
    assert ("-3", "0") in [tuple(r) for r in rows]
    assert (None, "1") in [tuple(r) for r in rows]

    for column in [
        "_source_file",
        "_ingestion_time",
        "_run_id",
    ]:
        assert column in df.columns
        assert df.filter(df[column].isNull()).count() == 0

    with manifest.open() as f:
        metadata = json.load(f)

    assert metadata["row_count"] == 2
    assert metadata["source_column_count"] == len(ingest.REQUIRED_COLUMNS)
    assert metadata["version"] == 1
    assert metadata["source_data_lines"] == 2
    assert metadata["corrupt_records"] == 0
    assert metadata["schema_hash"] == ingest.schema_hash(ingest.REQUIRED_COLUMNS)
    assert metadata["code_version"]
    assert metadata["status"] == "SUCCESS"
    assert metadata["checksum_sha256"] == ingest.file_checksum(source)


def test_unchanged_file_is_not_hashed_again(spark, tmp_path, monkeypatch):
    source = tmp_path / "flights_2025_8.csv"
    create_flight_csv(source)
    ingest_flights(spark, source, tmp_path)

    def no_hash(path):
        raise AssertionError("the file was hashed again")

    monkeypatch.setattr(ingest, "file_checksum", no_hash)
    assert ingest_flights(spark, source, tmp_path) == "skipped"

    monkeypatch.setenv("DAT535_VERIFY_CHECKSUMS", "1")
    with pytest.raises(AssertionError, match="hashed again"):
        ingest_flights(spark, source, tmp_path)


def test_reingest_missing_bronze_data(spark, tmp_path):
    source = tmp_path / "flights_2025_8.csv"
    create_flight_csv(source)
    ingest_flights(spark, source, tmp_path)

    output = tmp_path / "data" / "bronze" / "flights" / "period=2025-08"
    for data_file in output.glob("*.parquet"):
        data_file.unlink()

    assert ingest_flights(spark, source, tmp_path) == "ingested"
    assert spark.read.parquet(str(output)).count() > 0


def test_multiline_csv_record(spark, tmp_path):
    source = tmp_path / "flights_2025_8.csv"
    create_flight_csv(source)
    fields = source.read_text().splitlines()[1].split(",")
    fields[-1] = '"N123\nAB"'
    with source.open("a") as f:
        f.write(",".join(fields) + "\n")

    assert ingest_flights(spark, source, tmp_path) == "ingested"
    manifest_path = tmp_path / "data" / "bronze" / "manifests" / "flights_2025_08.json"
    manifest = json.loads(manifest_path.read_text())
    assert manifest["row_count"] == manifest["source_data_lines"] == 4
    assert manifest["corrupt_records"] >= 1


def test_revised_source_becomes_new_version(spark, tmp_path):
    bronze = tmp_path / "data" / "bronze"

    source = tmp_path / "flights_2025_3.csv"
    create_flight_csv(source)

    assert ingest_flights(spark, source, tmp_path) == "ingested"
    first = json.loads((bronze / "manifests" / "flights_2025_03.json").read_text())

    with source.open("a") as f:
        f.write("2025-03-03,AA,JFK,LAX,15,0\n")

    assert ingest_flights(spark, source, tmp_path) == "revised"

    manifest = json.loads((bronze / "manifests" / "flights_2025_03.json").read_text())
    assert manifest["version"] == 2
    assert manifest["row_count"] == 3
    assert manifest["corrupt_records"] == 1
    kept = spark.read.parquet(str(bronze / "flights" / "period=2025-03"))
    assert (
        kept.filter("_corrupt_record IS NOT NULL")
        .first()["_corrupt_record"]
        .startswith("2025-03-03,AA")
    )
    assert manifest["checksum_sha256"] != first["checksum_sha256"]

    old = manifest["superseded"]
    assert [v["version"] for v in old] == [1]
    assert old[0]["checksum_sha256"] == first["checksum_sha256"]

    assert spark.read.parquet(str(bronze / old[0]["path"])).count() == 2
    assert spark.read.parquet(str(bronze / "flights" / "period=2025-03")).count() == 3

    assert ingest_flights(spark, source, tmp_path) == "skipped"


def test_crash_before_manifest_is_recovered(spark, tmp_path):
    bronze = tmp_path / "data" / "bronze"
    manifest = bronze / "manifests" / "flights_2025_05.json"

    source = tmp_path / "flights_2025_5.csv"
    create_flight_csv(source)
    ingest_flights(spark, source, tmp_path)

    before = json.loads(manifest.read_text())
    manifest.unlink()

    assert ingest_flights(spark, source, tmp_path) == "recovered"
    assert json.loads(manifest.read_text()) == before


def test_unfinished_output_is_replaced(spark, tmp_path):
    bronze = tmp_path / "data" / "bronze"

    leftover = bronze / "flights" / "period=2025-06"
    leftover.mkdir(parents=True)
    (leftover / "part-0000.parquet").write_bytes(b"half written")

    source = tmp_path / "flights_2025_6.csv"
    create_flight_csv(source)

    assert ingest_flights(spark, source, tmp_path) == "ingested"
    assert spark.read.parquet(str(leftover)).count() == 2
    assert not any((bronze / "_staging").iterdir())


def test_airport_ingestion(spark, tmp_path):
    source = tmp_path / "data" / "raw" / "openflights_airports.dat"
    create_airport_file(source)

    ingest.ingest_airports(spark, tmp_path / "data" / "raw", tmp_path / "data" / "bronze")

    output = tmp_path / "data" / "bronze" / "airports"
    manifest = tmp_path / "data" / "bronze" / "manifests" / "airports.json"

    assert output.is_dir()
    assert manifest.is_file()

    df = spark.read.parquet(str(output))

    assert df.count() == 2
    assert len(df.columns) == 17

    codes = {row.IATA for row in df.select("IATA").collect()}
    assert codes == {"JFK", "LAX"}

    assert dict(df.dtypes)["Latitude"] == "string"

    with manifest.open() as f:
        metadata = json.load(f)

    assert metadata["row_count"] == 2
    assert metadata["source_column_count"] == 14
    assert metadata["status"] == "SUCCESS"

    ingest.ingest_airports(spark, tmp_path / "data" / "raw", tmp_path / "data" / "bronze")

    assert spark.read.parquet(str(output)).count() == 2


def test_revised_airport_source(spark, tmp_path):
    bronze = tmp_path / "data" / "bronze"

    source = tmp_path / "data" / "raw" / "openflights_airports.dat"
    create_airport_file(source)

    ingest.ingest_airports(spark, tmp_path / "data" / "raw", tmp_path / "data" / "bronze")

    with source.open("a") as f:
        f.write(
            '3,"Test Airport","City","Country",'
            '"TST","KTST",1,2,3,0,"U","UTC",'
            '"airport","OurAirports"\n'
        )

    assert (
        ingest.ingest_airports(spark, tmp_path / "data" / "raw", tmp_path / "data" / "bronze")
        == "revised"
    )

    manifest = json.loads((bronze / "manifests" / "airports.json").read_text())
    assert manifest["version"] == 2
    assert spark.read.parquet(str(bronze / "airports")).count() == 3
    assert spark.read.parquet(str(bronze / manifest["superseded"][0]["path"])).count() == 2


@pytest.mark.parametrize(
    "months,allow_partial,status,missing",
    [
        (range(1, 13), False, "COMPLETE", []),
        ([m for m in range(1, 13) if m != 7], False, "INCOMPLETE", [7]),
        ([1, 2, 3], True, "PARTIAL", []),
        ([1, 3], True, "INCOMPLETE", [2]),
    ],
)
def test_monthly_delivery(tmp_path, months, allow_partial, status, missing):
    files = [tmp_path / f"flights_2025_{month}.csv" for month in months]

    receipt = ingest.verify_monthly_delivery(files, 2025, allow_partial=allow_partial)

    assert receipt["status"] == status
    assert receipt["missing_months"] == missing
    assert receipt["received_count"] == len(files)
    assert receipt["duplicate_months"] == {}


def test_duplicate_monthly_delivery(tmp_path):
    files = [tmp_path / f"flights_2025_{month}.csv" for month in range(1, 13)]

    files.append(tmp_path / "another_flights_2025_7.csv")

    receipt = ingest.verify_monthly_delivery(files, 2025)

    assert receipt["status"] == "INCOMPLETE"
    assert "7" in receipt["duplicate_months"]


def test_find_csv_files(tmp_path):
    for year, month in [(2024, 1), (2025, 1), (2025, 2)]:
        folder = tmp_path / str(year)
        folder.mkdir(exist_ok=True)
        (folder / f"On_Time_Reporting_Carrier_x_{year}_{month}.csv").touch()

    (tmp_path / "notes").mkdir()

    found = ingest.find_csv_files(tmp_path)

    assert sorted(found) == [2024, 2025]
    assert len(found[2025]) == 2
    assert list(ingest.find_csv_files(tmp_path, [2025])) == [2025]

    with pytest.raises(FileNotFoundError):
        ingest.find_csv_files(tmp_path, [2023])

    optional = ingest.find_csv_files(tmp_path, [2025, 2026], optional_years={2026})
    assert list(optional) == [2025]


def test_bronze_keeps_year_month_columns(spark, tmp_path):

    source = tmp_path / "flights_2025_7.csv"
    create_flight_csv(source, extra={"Year": "2025", "Month": "7"})

    ingest_flights(spark, source, tmp_path)

    df = spark.read.parquet(str(tmp_path / "data" / "bronze" / "flights"))
    row = df.select("Year", "Month", "period").first()

    assert (row.Year, row.Month) == ("2025", "7")
    assert str(row.period) == "2025-07"


def test_required_columns_cover_silver():
    from silver import flights

    assert set(flights.FLIGHT_COLUMNS) <= set(ingest.REQUIRED_COLUMNS)


def test_missing_column_fails(spark, tmp_path):
    source = tmp_path / "flights_2025_4.csv"
    create_flight_csv(source, drop=("ArrDelay",))

    with pytest.raises(ValueError, match="ArrDelay"):
        ingest_flights(spark, source, tmp_path)

    bronze = tmp_path / "data" / "bronze"
    assert not (bronze / "flights" / "period=2025-04").exists()
    assert not (bronze / "manifests" / "flights_2025_04.json").exists()


def test_old_year_missing_december(tmp_path):
    year_dir = tmp_path / "raw" / "2000"
    year_dir.mkdir(parents=True)
    for month in range(1, 12):
        (year_dir / f"On_Time_Reporting_Carrier_x_2000_{month}.csv").touch()

    with pytest.raises(RuntimeError, match="Incomplete delivery for 2000"):
        ingest.run(source_dir=tmp_path / "raw", data_dir=tmp_path / "out")

    receipt = json.loads(
        (tmp_path / "out" / "bronze" / "manifests" / "delivery_2000.json").read_text()
    )
    assert receipt["missing_months"] == [12]


def test_lost_rows_stop_the_ingestion(spark, tmp_path, monkeypatch):
    bronze = tmp_path / "data" / "bronze"

    source = tmp_path / "flights_2025_9.csv"
    create_flight_csv(source)

    monkeypatch.setattr(ingest, "count_nonempty_lines", lambda path, header=True: 3)

    with pytest.raises(ValueError, match="3 expected, 2 read"):
        ingest_flights(spark, source, tmp_path)

    assert not (bronze / "flights" / "period=2025-09").exists()
    assert not (bronze / "manifests" / "flights_2025_09.json").exists()
    assert not any((bronze / "_staging").iterdir())


def test_count_nonempty_lines(tmp_path):
    path = tmp_path / "file.csv"
    path.write_bytes(b"a,b\r\n1,2\r\n\r\n3,4")

    assert ingest.count_nonempty_lines(path) == 2
    assert ingest.count_nonempty_lines(path, header=False) == 3


def test_download_retries_and_404(tmp_path, monkeypatch):
    import io
    import urllib.error

    calls = []

    def flaky(url, timeout):
        calls.append(url)
        if len(calls) < 3:
            raise urllib.error.URLError("connection reset")
        return io.BytesIO(b"content")

    monkeypatch.setattr(download.urllib.request, "urlopen", flaky)
    monkeypatch.setattr(download.time, "sleep", lambda seconds: None)

    target = tmp_path / "file.zip"
    assert download.download("http://example/file.zip", target) is True
    assert len(calls) == 3
    assert target.read_bytes() == b"content"
    assert not (tmp_path / "file.zip.part").exists()

    def missing(url, timeout):
        raise urllib.error.HTTPError(url, 404, "Not Found", None, None)

    monkeypatch.setattr(download.urllib.request, "urlopen", missing)
    assert download.download("http://example/other.zip", tmp_path / "other.zip") is False

    def down(url, timeout):
        raise urllib.error.URLError("no network")

    monkeypatch.setattr(download.urllib.request, "urlopen", down)
    with pytest.raises(urllib.error.URLError):
        download.download("http://example/third.zip", tmp_path / "third.zip")


def test_broken_zip_is_removed(tmp_path):
    broken = tmp_path / "flights.zip"
    broken.write_bytes(b"this is not a zip file")

    with pytest.raises(RuntimeError, match="Invalid ZIP removed"):
        download.extract_csv(broken, tmp_path)

    assert not broken.exists()


def test_previous_year_just_after_new_year(tmp_path):
    def delivery(months, allow_partial):
        files = [tmp_path / f"flights_2026_{month}.csv" for month in months]
        return ingest.verify_monthly_delivery(files, 2026, allow_partial=allow_partial)

    # Early January 2027: BTS has published 2026 through October.
    through_october = delivery(range(1, 11), allow_partial=True)
    assert through_october["status"] == "PARTIAL"
    assert through_october["missing_months"] == []

    # Once the year is no longer allowed to be partial, the missing months are named.
    too_late = delivery(range(1, 11), allow_partial=False)
    assert too_late["status"] == "INCOMPLETE"
    assert too_late["missing_months"] == [11, 12]

    # A fully published year is complete either way.
    assert delivery(range(1, 13), allow_partial=False)["status"] == "COMPLETE"
    assert delivery(range(1, 13), allow_partial=True)["status"] == "COMPLETE"

    # A gap between received months is never accepted.
    with_gap = delivery([1, 2, 3, 4, 5, 7, 8, 9, 10], allow_partial=True)
    assert with_gap["status"] == "INCOMPLETE"
    assert with_gap["missing_months"] == [6]


def test_weather_download_failure(tmp_path, monkeypatch):
    from types import SimpleNamespace

    stations = [{"iata": "JFK", "weather_station": "JFK"}]
    lookup = SimpleNamespace(select=lambda *columns: SimpleNamespace(collect=lambda: stations))
    spark = SimpleNamespace(read=SimpleNamespace(parquet=lambda path: None))

    monkeypatch.setattr(download, "airports_in_flights", lambda *args: {"JFK"})
    monkeypatch.setattr(download, "download", lambda url, target, looks_right=None: False)
    monkeypatch.setattr(download.time, "sleep", lambda seconds: None)

    with pytest.raises(RuntimeError, match="2025-03"):
        download.download_weather(
            spark, tmp_path, tmp_path / "bronze", [(2025, 3)], lambda spark, airports: lookup
        )


def test_conflicting_bronze_manifests(tmp_path):
    output = tmp_path / "bronze"
    output.mkdir()
    (output / "part-00000.parquet").write_bytes(b"test data")

    external = tmp_path / "manifest.json"

    previous = {
        "run_id": "old",
        "checksum_sha256": "aaa",
        "version": 1,
        "bronze_format": ingest.BRONZE_FORMAT,
        "status": "SUCCESS",
    }

    embedded = {
        **previous,
        "run_id": "new",
        "checksum_sha256": "bbb",
        "version": 2,
    }

    external.write_text(json.dumps(previous))
    (output / "_manifest.json").write_text(json.dumps(embedded))

    assert ingest.ingestion_state(external, output, "bbb") == (
        "recover",
        embedded,
    )

    with pytest.raises(RuntimeError, match="Conflicting Bronze manifests"):
        ingest.ingestion_state(external, output, "aaa")
