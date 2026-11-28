import csv
import json
import os
import sys
from datetime import datetime, timedelta

import pytest

import run_pipeline
from bronze import download, ingest
from silver import clean, quality

FLIGHTS = [
    {
        "FlightDate": "2025-01-01",
        "Reporting_Airline": "AA",
        "Flight_Number_Reporting_Airline": "100",
        "Origin": "JFK",
        "Dest": "LAX",
        "CRSDepTime": "0930",
        "DepTime": "0935",
        "DepDelay": "5",
        "CRSArrTime": "1245",
        "ArrTime": "1255",
        "ArrDelay": "10",
        "Cancelled": "0",
        "Diverted": "0",
        "CRSElapsedTime": "375",
        "Distance": "2475",
    },
    {
        "FlightDate": "2025-01-02",
        "Reporting_Airline": "AA",
        "Flight_Number_Reporting_Airline": "101",
        "Origin": "LAX",
        "Dest": "JFK",
        "CRSDepTime": "0800",
        "DepTime": "0800",
        "DepDelay": "0",
        "CRSArrTime": "1630",
        "ArrTime": "1640",
        "ArrDelay": "10",
        "Cancelled": "0",
        "Diverted": "0",
        "CRSElapsedTime": "330",
        "Distance": "2475",
    },
    {
        "FlightDate": "2025-01-03",
        "Reporting_Airline": "DL",
        "Flight_Number_Reporting_Airline": "200",
        "Origin": "JFK",
        "Dest": "LAX",
        "CRSDepTime": "1000",
        "DepTime": "",
        "DepDelay": "",
        "CRSArrTime": "1315",
        "ArrTime": "",
        "ArrDelay": "",
        "Cancelled": "1",
        "Diverted": "0",
        "CRSElapsedTime": "375",
        "Distance": "2475",
    },
]

AIRPORTS = [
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
    ],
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
    ],
]


def write_raw(raw, columns=ingest.REQUIRED_COLUMNS, month=1, flights=FLIGHTS):
    year_dir = raw / "2025"
    year_dir.mkdir(parents=True, exist_ok=True)

    path = (
        year_dir / f"On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_2025_{month}.csv"
    )
    with path.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(flights)

    with (raw / "openflights_airports.dat").open("w", newline="") as f:
        csv.writer(f).writerows(AIRPORTS)

    write_weather(raw, month)


def write_weather(raw, month, temperature="50.00"):
    folder = raw / "weather" / "2025"
    folder.mkdir(parents=True, exist_ok=True)

    start = datetime(2025, month, 1) - timedelta(days=1)
    with (folder / f"weather_2025_{month}.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["station", "valid", *ingest.WEATHER_FIELDS])
        for hour in range(24 * 36):
            valid = (start + timedelta(hours=hour, minutes=52)).strftime("%Y-%m-%d %H:%M")
            for station in ("JFK", "LAX"):
                writer.writerow(
                    [
                        station,
                        valid,
                        temperature,
                        "40.00",
                        "5.00",
                        "",
                        "10.00",
                        "0.00",
                        "",
                        "CLR",
                        "",
                    ]
                )


def in_month(month, **changes):
    return [
        {**flight, "FlightDate": flight["FlightDate"].replace("-01-", f"-{month:02d}-"), **changes}
        for flight in FLIGHTS
    ]


@pytest.fixture
def pipeline(tmp_path, monkeypatch):
    raw, out = tmp_path / "raw", tmp_path / "out"
    monkeypatch.setenv("DAT535_RAW_DIR", str(raw))
    monkeypatch.setenv("DAT535_OUTPUT_DIR", str(out))
    monkeypatch.delenv("DAT535_YEARS", raising=False)
    monkeypatch.delenv("DAT535_FULL_REFRESH", raising=False)
    monkeypatch.setenv("DAT535_PARTIAL_YEARS", "2025")
    return raw, out


def read_pointer(path):
    return json.loads((path / "_READY.json").read_text())


def read_history(out):
    lines = (out / "silver" / "quality_history.jsonl").read_text().splitlines()
    return [json.loads(line) for line in lines]


def test_failed_silver_keeps_old_runs(pipeline, monkeypatch):
    raw, out = pipeline
    write_raw(raw)

    results = run_pipeline.run_stages(["bronze", "silver", "gold"])

    assert [r["status"] for r in results.values()] == ["success"] * 3

    silver_ready = read_pointer(out / "silver")
    gold_ready = read_pointer(out / "gold")
    assert gold_ready["silver_run_id"] == silver_ready["run_id"]

    log = json.loads((out / "logs" / "last_run.json").read_text())

    assert log["stages"]["silver"]["run_id"] == silver_ready["run_id"]
    assert log["stages"]["gold"]["run_id"] == gold_ready["run_id"]
    assert log["stages"]["gold"]["silver_run_id"] == silver_ready["run_id"]
    assert log["code_version"]
    assert "github" in log

    report = silver_report(out)
    assert report["quality_gate"]["status"] == "PASS"
    assert report["accepted_records"] == 3
    assert report["missing_utc"] == 0

    strict = dict(quality.QUALITY_LIMITS, max_rejected_pct=-1)
    monkeypatch.setattr(quality, "QUALITY_LIMITS", strict)

    results = run_pipeline.run_stages(["silver", "gold"])

    assert results["silver"]["status"] == "failed"
    assert "quality gate failed" in results["silver"]["error"]
    assert results["gold"]["status"] == "skipped"

    assert read_pointer(out / "silver")["run_id"] == silver_ready["run_id"]
    assert read_pointer(out / "gold")["run_id"] == gold_ready["run_id"]

    runs = {p.name for p in (out / "silver" / "runs").iterdir()}
    failed_run = (runs - {silver_ready["run_id"]}).pop()
    failed_report = json.loads(
        (out / "silver" / "runs" / failed_run / "quality_report.json").read_text()
    )
    assert failed_report["quality_gate"]["status"] == "FAIL"
    assert [h["gate_status"] for h in read_history(out)][:2] == ["PASS", "FAIL"]

    monkeypatch.setattr(quality, "QUALITY_LIMITS", dict(strict, max_rejected_pct=1.0))
    monkeypatch.setenv("DAT535_FULL_REFRESH", "1")

    def crash(*args, **kwargs):
        raise RuntimeError("simulated crash before publishing")

    monkeypatch.setattr(clean, "publish_run", crash)
    runs_before = {p.name for p in (out / "silver" / "runs").iterdir()}

    results = run_pipeline.run_stages(["silver", "gold"])

    assert results["silver"]["status"] == "failed"
    assert results["gold"]["status"] == "skipped"
    assert read_pointer(out / "silver")["run_id"] == silver_ready["run_id"]

    crashed = ({p.name for p in (out / "silver" / "runs").iterdir()} - runs_before).pop()
    assert (out / "silver" / "runs" / crashed / "flights").is_dir()


def test_missing_column_stops_pipeline(pipeline, monkeypatch):
    raw, out = pipeline
    without_arr_delay = [c for c in ingest.REQUIRED_COLUMNS if c != "ArrDelay"]
    write_raw(raw, columns=without_arr_delay)

    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "all"])
    exit_code = run_pipeline.main()

    assert exit_code == 1
    assert not (out / "silver").exists()
    assert not (out / "gold").exists()

    log = json.loads(next((out / "logs").glob("pipeline_*.json")).read_text())
    assert log["stages"]["bronze"]["status"] == "failed"
    assert "ArrDelay" in log["stages"]["bronze"]["error"]
    assert log["stages"]["silver"]["status"] == "skipped"
    assert log["stages"]["gold"]["status"] == "skipped"


def silver_report(out):
    run_id = read_pointer(out / "silver")["run_id"]
    return json.loads((out / "silver" / "runs" / run_id / "quality_report.json").read_text())


def gold_manifest(out):
    run_id = read_pointer(out / "gold")["run_id"]
    return json.loads((out / "gold" / "runs" / run_id / "manifest.json").read_text())


def test_incremental_runs(pipeline):
    raw, out = pipeline
    stages = ["bronze", "silver", "gold"]

    write_raw(raw)
    assert [r["status"] for r in run_pipeline.run_stages(stages).values()] == ["success"] * 3

    first = silver_report(out)
    first_gold = gold_manifest(out)
    assert first["processed_periods"] == ["2025-01"]
    assert first["reused_periods"] == []
    assert set(first_gold["datasets"]) == {
        "airline_performance",
        "reported_reasons",
        "airport_performance",
        "weekday_hour_performance",
        "daily_trends",
        "weather_at_origin",
        "weather_origin_destination",
    }

    assert first["missing_origin_weather"] == 0 and first["missing_destination_weather"] == 0
    assert first["partitions"]["2025-01"]["weather"]["airports"] == 2
    assert first["partitions"]["2025-01"]["enrichment_details"] == []

    results = run_pipeline.run_stages(stages)
    assert results["silver"]["up_to_date"] and results["gold"]["up_to_date"]
    assert silver_report(out)["silver_run_id"] == first["silver_run_id"]
    assert gold_manifest(out)["run_id"] == first_gold["run_id"]

    # February arrives with one row twice.
    february = in_month(2)
    write_raw(raw, month=2, flights=[*february, february[0]])
    run_pipeline.run_stages(stages)

    second = silver_report(out)
    assert second["processed_periods"] == ["2025-02"]
    assert second["reused_periods"] == ["2025-01"]
    assert second["accepted_records"] == 6
    assert second["source_records"] == 7
    assert second["duplicates_removed"] == 1
    assert second["partitions"]["2025-01"]["source_run"] == first["silver_run_id"]
    assert second["partitions"]["2025-01"]["enrichment_details"] == []
    assert second["partitions"]["2025-02"]["source_run"] == second["silver_run_id"]

    january = (
        out / "silver" / "runs" / second["silver_run_id"] / "flights" / "year=2025" / "month=1"
    )
    parquet = next(january.glob("*.parquet"))
    assert parquet.stat().st_nlink == 2

    second_gold = gold_manifest(out)
    assert second_gold["silver_run_id"] == second["silver_run_id"]
    assert second_gold["source_metrics"]["total_flights"] == 6
    assert second_gold["datasets"]["daily_trends"]["aggregate_rows"] == 6

    late = {"ArrDelay": "45", "CarrierDelay": "45"}
    revised = [
        {**FLIGHTS[0], **late, "ArrTime": "1330"},
        {**FLIGHTS[1], **late, "ArrTime": "1715"},
        FLIGHTS[2],
    ]
    write_raw(raw, month=1, flights=revised)
    run_pipeline.run_stages(stages)

    receipt = json.loads((out / "bronze" / "manifests" / "delivery_2025.json").read_text())
    manifest = json.loads((out / "bronze" / "manifests" / "flights_2025_01.json").read_text())
    assert receipt["revised_months"] == [1]
    assert manifest["version"] == 2
    assert (out / "bronze" / manifest["superseded"][0]["path"]).is_dir()

    third = silver_report(out)
    assert third["processed_periods"] == ["2025-01"]
    assert third["reused_periods"] == ["2025-02"]
    assert third["partitions"]["2025-01"]["bronze_version"] == 2
    assert third["partitions"]["2025-02"]["source_run"] == second["silver_run_id"]

    third_gold = gold_manifest(out)
    assert third_gold["silver_run_id"] == third["silver_run_id"]
    assert third_gold["source_metrics"]["arrival_delayed_15_flights"] == 2
    assert third_gold["source_metrics"]["total_flights"] == 6

    write_weather(raw, 2, temperature="14.00")
    results = run_pipeline.run_stages(stages)

    assert results["bronze"]["receipts"][2025]["weather_revised_months"] == [2]

    weather_manifest = json.loads(
        (out / "bronze" / "manifests" / "weather_2025_02.json").read_text()
    )
    assert weather_manifest["version"] == 2

    fourth = silver_report(out)
    assert fourth["processed_periods"] == ["2025-02"]
    assert fourth["reused_periods"] == ["2025-01"]

    fourth_gold = gold_manifest(out)
    assert fourth_gold["silver_run_id"] == fourth["silver_run_id"]
    assert fourth_gold["source_metrics"]["total_flights"] == 6


def test_no_weather_fails_the_gate(pipeline):
    raw, out = pipeline
    write_raw(raw)
    for file in (raw / "weather" / "2025").glob("*.csv"):
        file.unlink()

    results = run_pipeline.run_stages(["bronze", "silver", "gold"])

    assert results["bronze"]["receipts"][2025]["weather_missing_months"] == [1]
    assert results["silver"]["status"] == "failed"
    assert "missing_weather_pct" in results["silver"]["error"]
    assert not (out / "silver" / "_READY.json").exists()


def test_month_with_no_accepted_flight_fails_the_gate(pipeline):
    raw, out = pipeline
    write_raw(raw)
    write_raw(raw, month=2, flights=FLIGHTS)

    results = run_pipeline.run_stages(["bronze", "silver", "gold"])

    assert results["silver"]["status"] == "failed"
    error = results["silver"]["error"]
    assert "quality gate failed" in error
    assert "2025-02: rejected_pct=100.0000" in error
    assert results["gold"]["status"] == "skipped"
    assert not (out / "silver" / "_READY.json").exists()

    failed_run = next((out / "silver" / "runs").iterdir())
    report = json.loads((failed_run / "quality_report.json").read_text())
    february = report["partitions"]["2025-02"]
    assert (february["source_records"], february["accepted_records"]) == (3, 0)
    assert february["rejected_records"] == 3
    assert february["rejection_reasons"]["date_outside_source_period"] == 3
    assert february["flight_totals"]["total_flights"] == 0
    assert report["accepted_records"] == 3
    assert report["before_after"]["ArrDelay"]["silver_missing"] == 1


def test_second_run_in_the_same_folder_is_refused(pipeline):
    raw, out = pipeline
    write_raw(raw)
    out.mkdir(parents=True)
    (out / ".pipeline.lock").write_text(str(os.getpid()))
    results = run_pipeline.run_stages(["bronze", "silver"])

    assert results["bronze"]["status"] == "failed"
    assert "Pipeline locked" in results["bronze"]["error"]
    assert results["silver"]["status"] == "skipped"
    assert not (out / "bronze").exists()


def test_weather_station_lookup(pipeline, monkeypatch):
    raw, out = pipeline
    write_raw(raw)
    weather_file = raw / "weather" / "2025" / "weather_2025_1.csv"
    weather_csv = weather_file.read_text()
    weather_file.unlink()
    monkeypatch.setenv("DAT535_YEARS", "2025")

    requested = []

    def fake_download(url, target, looks_right=None):
        if target.exists():
            return True
        if target.suffix == ".zip":
            return False  # BTS has not published the next month.
        requested.append(url)
        target.write_text(weather_csv)
        return True

    monkeypatch.setattr(download, "download", fake_download)
    monkeypatch.setattr(download.time, "sleep", lambda seconds: None)

    assert run_pipeline.run_stages(["bronze"])["bronze"]["status"] == "success"

    # One request for January, for the stations of the two airports in the flights.
    assert len(requested) == 1
    assert "station=JFK" in requested[0] and "station=LAX" in requested[0]
    assert (out / "bronze" / "manifests" / "weather_2025_01.json").is_file()


def test_unknown_airport_blocks_weather_download(pipeline, monkeypatch):
    raw, _ = pipeline
    write_raw(raw, flights=in_month(1, Origin="ZZZ"))

    weather_file = raw / "weather" / "2025" / "weather_2025_1.csv"
    weather_file.unlink()

    monkeypatch.setenv("DAT535_YEARS", "2025")

    def fake_download(url, target, looks_right=None):
        if target.exists():
            return True
        if target.suffix == ".zip":
            return False
        pytest.fail("Weather download must not run for unknown airports")

    monkeypatch.setattr(download, "download", fake_download)

    result = run_pipeline.run_stages(["bronze"])["bronze"]

    assert result["status"] == "failed"
    assert "ZZZ" in result["error"]
    assert "Missing airport references" in result["error"]
    assert not weather_file.exists()
