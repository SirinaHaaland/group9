import json

import pytest
from helpers import (
    GATE_LIMITS,
    bronze_frame,
    flight_row,
    gate_report,
    process_flights,
)

from silver.quality import (
    FLIGHT_TOTALS,
    WRITTEN_METRICS,
    bronze_null_counts,
    column_quality,
    enrichment_details,
    quality_gate,
    save_history,
    silver_null_counts,
    volume_failures,
)


def test_quality_gate_pass():
    assert quality_gate(gate_report(), GATE_LIMITS)["status"] == "PASS"


@pytest.mark.parametrize(
    "overrides",
    [
        {"rejected_records": 50},
        {"unmatched_origin_records": 1},
        {"actual_arrival_mismatches": 5},
        {"identity_conflicts": 1},
        {"source_records": 0},
        {"missing_utc": 1},
        {
            "scheduled_arrival_checked": 0,
            "actual_departure_checked": 0,
            "actual_arrival_checked": 0,
        },
        {"scheduled_arrival_checked": 900},
        {"missing_origin_weather": 50},
    ],
)
def test_quality_gate_fail(overrides):
    result = quality_gate(gate_report(**overrides), GATE_LIMITS)

    assert result["status"] == "FAIL"
    assert result["failures"]


def test_quality_history(tmp_path):
    path = tmp_path / "silver" / "quality_history.jsonl"

    for run_id, rejected in [("run-1", 10), ("run-2", 50)]:
        report = gate_report(rejected_records=rejected)
        report.update(
            silver_run_id=run_id,
            created_utc="2025-01-01T00:00:00+00:00",
            code_version="abc123",
            duplicates_removed=0,
            quality_warnings=[],
            processed_periods=["2025-01"],
            reused_periods=[],
        )
        report["quality_gate"] = quality_gate(report, GATE_LIMITS)
        save_history(path, report)

    lines = [json.loads(line) for line in path.read_text().splitlines()]

    assert [line["silver_run_id"] for line in lines] == ["run-1", "run-2"]
    assert [line["gate_status"] for line in lines] == ["PASS", "FAIL"]
    assert lines[1]["rejected_pct"] == 5.0
    assert lines[0]["code_version"] == "abc123"


def test_column_quality_counts(spark):
    rows = [
        flight_row(),
        flight_row(DepDelay="abc"),
        flight_row(ArrDelay=""),
    ]
    bronze = bronze_frame(spark, rows).agg(*bronze_null_counts()).first()

    silver = process_flights(spark, rows).agg(*silver_null_counts()).first()

    profile = column_quality(bronze.asDict(), silver.asDict())

    assert profile["DepDelay"]["silver_column"] == "departure_delay"
    assert profile["DepDelay"]["bronze_unparseable"] == 1
    assert profile["DepDelay"]["silver_missing"] == 1
    assert profile["ArrDelay"]["bronze_missing"] == 1
    assert profile["Origin"]["bronze_unparseable"] == 0
    assert profile["FlightDate"]["bronze_missing"] == 0


def test_all_limits_checked():
    from silver.quality import QUALITY_LIMITS

    result = quality_gate(gate_report(), {})
    assert result["status"] == "PASS"

    assert {key.split("_", 1)[1] for key in QUALITY_LIMITS} <= set(result["measures"])


def test_derived_limits():
    from tools.derive_limits import derive

    months = {
        f"2025-{m:02d}": {
            "rows": 600_000,
            "rejected_pct": 0.0,
            "unmatched_airport_pct": 0.0,
            "time_mismatch_pct": 0.002,
            "identity_conflicts": 0,
            "missing_utc": 0,
            "time_check_coverage_pct": 100.0,
            "missing_weather_pct": 0.5,
        }
        for m in range(1, 7)
    }
    months["2025-02"].update(rows=540_000, time_mismatch_pct=0.03, time_check_coverage_pct=99.99)

    result = derive(months)

    assert result["limits"]["max_time_mismatch_pct"] == 0.15
    assert result["limits"]["max_rejected_pct"] == 0.01
    assert result["limits"]["max_missing_weather_pct"] == 2.5
    assert result["limits"]["max_missing_utc"] == 0
    assert result["limits"]["min_time_check_coverage_pct"] == 99.95
    assert result["min_period_rows_pct_of_median"] == 67
    assert result["evidence"]["time_mismatch_pct"]["worst_month"] == "2025-02"


def test_volume_check():
    partitions = {f"2025-{month:02d}": {"source_records": 600_000} for month in range(1, 5)}
    partitions["2025-05"] = {"source_records": 200_000}

    failures = volume_failures(partitions, ["2025-04", "2025-05"])

    assert len(failures) == 1
    assert "2025-05" in failures[0]

    assert volume_failures(dict(list(partitions.items())[-2:]), ["2025-05"]) == []


def month(rows, rejected, mismatches=0):
    return {
        "source_records": rows,
        "duplicates_removed": 0,
        "identity_conflicts": 0,
        "accepted_records": rows - rejected,
        "rejected_records": rejected,
        "rejection_reasons": {},
        "flight_totals": dict.fromkeys(FLIGHT_TOTALS, 0),
        "column_counts": {"bronze": {}, "silver": {}},
        "weather": {},
        "metrics": {
            **dict.fromkeys(WRITTEN_METRICS, 0),
            "scheduled_arrival_mismatches": mismatches,
            "actual_departure_mismatches": 0,
            "actual_arrival_mismatches": 0,
            "scheduled_arrival_checked": rows - rejected,
            "actual_departure_checked": rows - rejected,
            "actual_arrival_checked": rows - rejected,
            "unmatched_origin_records": 0,
            "unmatched_destination_records": 0,
            "missing_utc": 0,
        },
    }


def test_gate_rejects_bad_new_month(monkeypatch):
    from silver import quality

    monkeypatch.setattr(quality, "QUALITY_LIMITS", GATE_LIMITS)

    partitions = {f"2025-{m:02d}": month(600_000, 0) for m in range(1, 12)}
    partitions["2025-12"] = month(600_000, 12_000)
    reused = [period for period in partitions if period != "2025-12"]

    totals, gate = quality.check_quality(partitions, processed=["2025-12"], reused=reused)

    assert quality.quality_gate(totals, GATE_LIMITS)["status"] == "PASS"
    assert gate["status"] == "FAIL"
    assert any(failure.startswith("2025-12: rejected_pct") for failure in gate["failures"])

    partitions["2025-12"] = month(600_000, 0)
    assert quality.check_quality(partitions, ["2025-12"], reused)[1]["status"] == "PASS"


def test_gate_checks_each_new_month(monkeypatch):
    from silver import quality

    monkeypatch.setattr(quality, "QUALITY_LIMITS", GATE_LIMITS)

    partitions = {f"2025-{m:02d}": month(600_000, 0) for m in range(1, 12)}
    partitions["2025-12"] = month(600_000, 12_000)

    totals, gate = quality.check_quality(partitions, processed=list(partitions), reused=[])

    assert quality.quality_gate(totals, GATE_LIMITS)["status"] == "PASS"
    assert gate["status"] == "FAIL"
    assert gate["failures"] == ["2025-12: rejected_pct=2.0000 > 1.0"]


def test_quality_warning_below_the_limit():
    from silver.quality import quality_warnings

    evidence = {
        "rejected_pct": {"max": 0.0002},
        "time_mismatch_pct": {"max": 0.02},
        "time_check_coverage_pct": {"min": 99.99},
        "rows_pct_of_median": {"min": 86.0, "median_rows": 600_000},
    }
    partitions = {
        "2026-01": month(600_000, 0, 10),
        "2026-02": month(480_000, 30, 900),
    }

    warnings = quality_warnings(partitions, ["2026-01", "2026-02"], evidence)

    assert len(warnings) == 3
    assert all(w.startswith("2026-02") for w in warnings)
    assert quality_warnings(partitions, ["2026-01"], evidence) == []


def test_limits_can_be_derived_when_the_limits_file_is_missing(tmp_path, monkeypatch):
    from common import config
    from common.publish import publish_run, write_json
    from tools import derive_limits

    silver = tmp_path / "silver"
    report = {"partitions": {f"2025-{m:02d}": month(1000 + m, rejected=1) for m in (1, 2, 3)}}
    write_json(silver / "runs" / "run-1" / "quality_report.json", report)
    publish_run(silver, "run-1", "quality_report.json")

    limits_file = tmp_path / "quality_limits.json"
    monkeypatch.setattr(config, "LIMITS_FILE", limits_file)
    monkeypatch.setattr(derive_limits, "DATA_DIR", tmp_path)
    monkeypatch.setattr("sys.argv", ["derive_limits.py", "--write"])

    derive_limits.main()

    written = json.loads(limits_file.read_text())
    assert written["months"] == 3
    assert set(written["limits"]) == set(GATE_LIMITS)


def test_missing_quality_limits(monkeypatch):
    from silver import quality

    monkeypatch.setattr(quality, "QUALITY_LIMITS", None)
    with pytest.raises(FileNotFoundError, match="Missing quality limits"):
        quality.require_limits()


@pytest.mark.parametrize(
    "change, problem",
    [
        ({"max_missing_weather_pct": None}, "no limit for missing_weather_pct"),
        ({"max_rejected_pct": "0.01"}, "max_rejected_pct is not a number"),
        ({"max_rejected_pct": float("nan")}, "max_rejected_pct is not a finite number"),
        ({"max_typo_pct": 1}, "max_typo_pct is not a known limit"),
        ({"most_rejected_pct": 1}, "most_rejected_pct is not a known limit"),
    ],
)
def test_incomplete_or_malformed_limits_are_refused(monkeypatch, change, problem):
    from silver import quality

    limits = {key: value for key, value in {**GATE_LIMITS, **change}.items() if value is not None}
    monkeypatch.setattr(quality, "QUALITY_LIMITS", limits)

    with pytest.raises(ValueError, match=problem):
        quality.require_limits()


def test_repository_limits():
    from silver import quality

    quality.require_limits()


def test_unmatched_airport_percentage():
    report = gate_report(
        accepted_records=100,
        unmatched_origin_records=100,
        unmatched_destination_records=100,
    )

    result = quality_gate(report, GATE_LIMITS)

    assert result["measures"]["unmatched_airport_pct"] == 100.0


def test_enrichment_details(spark):
    flights = spark.createDataFrame(
        [
            (2026, 8, "ATL", "DJT", "Atlanta", None, "fair", None),
            (2026, 8, "DJT", "ATL", None, "Atlanta", None, "fair"),
            (2026, 8, "JFK", "ATL", "New York", "Atlanta", None, "fair"),
            (2026, 8, "JFK", "ATL", "New York", "Atlanta", None, "fair"),
            (2026, 9, "ATL", "JFK", "Atlanta", "New York", "fair", "fair"),
        ],
        "year int, month int, origin string, destination string, "
        "origin_airport_name string, destination_airport_name string, "
        "origin_weather string, destination_weather string",
    )

    details = enrichment_details(flights)

    assert set(details) == {"2026-08"}
    assert [
        (row["airport"], row["role"], row["unmatched"], row["missing_weather"])
        for row in details["2026-08"]
    ] == [
        ("DJT", "destination", 1, 1),
        ("DJT", "origin", 1, 1),
        ("JFK", "origin", 0, 2),
    ]
