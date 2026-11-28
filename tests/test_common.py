import json
import os

import pytest

from common.publish import current_run, pipeline_lock, prune_runs, publish_run


def make_run(layer, run_id, age, finished=True):
    run_dir = layer / "runs" / run_id
    run_dir.mkdir(parents=True)
    if finished:
        (run_dir / "report.json").write_text("{}")
    os.utime(run_dir, (age, age))
    return run_dir


def test_nothing_published(tmp_path):
    with pytest.raises(RuntimeError, match="No published run"):
        current_run(tmp_path)


def test_publish_updates_pointer(tmp_path):
    first = make_run(tmp_path, "run-1", 1)
    publish_run(tmp_path, "run-1", "report.json")
    assert current_run(tmp_path) == first

    make_run(tmp_path, "run-2", 2)
    assert current_run(tmp_path) == first
    assert json.loads((tmp_path / "_READY.json").read_text())["run_id"] == "run-1"


def test_unfinished_run_not_published(tmp_path):
    make_run(tmp_path, "run-1", 1, finished=False)

    with pytest.raises(RuntimeError, match="Cannot publish run"):
        publish_run(tmp_path, "run-1", "report.json")

    assert not (tmp_path / "_READY.json").exists()


def test_prune_protected_runs(tmp_path):
    for number in range(1, 7):
        make_run(tmp_path, f"run-{number}", age=number)
    publish_run(tmp_path, "run-1", "report.json")

    removed = prune_runs(tmp_path, keep=2, protect={"run-3"})

    assert sorted(removed) == ["run-2", "run-4"]
    left = sorted(p.name for p in (tmp_path / "runs").iterdir())
    assert left == ["run-1", "run-3", "run-5", "run-6"]

    assert (tmp_path / "reports" / "run-2_report.json").is_file()
    assert (tmp_path / "reports" / "run-4_report.json").is_file()


def test_only_one_run_at_a_time(tmp_path):
    with pipeline_lock(tmp_path):
        assert (tmp_path / ".pipeline.lock").read_text() == str(os.getpid())

        with pytest.raises(RuntimeError, match="Pipeline locked"), pipeline_lock(tmp_path):
            pass

    assert not (tmp_path / ".pipeline.lock").exists()


def test_concurrent_lock_acquisition(tmp_path, monkeypatch):
    from common import publish

    def lock_already_created(*args):
        raise FileExistsError

    monkeypatch.setattr(publish.os, "open", lock_already_created)

    with pytest.raises(RuntimeError, match="Pipeline already locked"), pipeline_lock(tmp_path):
        pass


def test_broken_published_run_is_an_error(tmp_path):
    from common.publish import published_manifest

    assert published_manifest(tmp_path, "report.json") is None

    make_run(tmp_path, "run-1", 1)
    publish_run(tmp_path, "run-1", "report.json")
    assert published_manifest(tmp_path, "report.json") == {}

    (tmp_path / "runs" / "run-1" / "report.json").unlink()
    with pytest.raises(RuntimeError, match="Missing report.json"):
        published_manifest(tmp_path, "report.json")


def test_stale_lock_recovery(tmp_path):
    (tmp_path / ".pipeline.lock").write_text("999999999")  # No such process.

    with pipeline_lock(tmp_path):
        assert (tmp_path / ".pipeline.lock").read_text() == str(os.getpid())


def test_auto_years():
    from datetime import datetime

    from common import config

    assert config.parse_years("auto", datetime(2027, 1, 1)) == [2026, 2027]
    assert config.parse_years("2024, 2025") == [2024, 2025]
    assert config.parse_years("") == []


def test_which_years_may_be_incomplete(monkeypatch):
    from datetime import datetime

    from common import config

    monkeypatch.setenv("DAT535_YEARS", "auto")
    monkeypatch.delenv("DAT535_PARTIAL_YEARS", raising=False)

    assert config.partial_years(datetime(2027, 1, 5)) == [2026, 2027]
    assert config.partial_years(datetime(2027, 3, 31)) == [2026, 2027]
    assert config.partial_years(datetime(2027, 4, 1)) == [2027]

    monkeypatch.setenv("DAT535_PARTIAL_YEARS", "2024, 2025")
    assert config.partial_years(datetime(2027, 1, 5)) == [2024, 2025]


def test_fingerprint_ignores_comments(tmp_path):
    from common.publish import fingerprint

    code = tmp_path / "step.py"
    code.write_text("LIMIT = 15\n")
    before = fingerprint(code)

    code.write_text("# the BTS definition of late\nLIMIT = 15  # minutes\n")
    assert fingerprint(code) == before

    code.write_text("LIMIT = 20\n")
    assert fingerprint(code) != before


def test_alerts():
    from run_pipeline import collect_alerts

    results = {
        "bronze": {
            "status": "success",
            "receipts": {2025: {"revised_months": [3], "schema_versions": {"a": [1]}}},
        },
        "silver": {
            "status": "success",
            "report": {"quality_warnings": ["2025-03: rejected_pct is high"]},
        },
        "gold": {"status": "success", "unknown_airlines": ["ZZ"]},
    }
    found = collect_alerts(results)

    assert [a["stage"] for a in found] == ["bronze", "silver", "gold"]
    assert {a["level"] for a in found} == {"warning"}
    assert "ZZ" in found[2]["message"]

    weather_revision = {
        "bronze": {
            "status": "success",
            "receipts": {2025: {"weather_revised_months": [2]}},
        },
    }

    alerts = collect_alerts(weather_revision)
    assert len(alerts) == 1
    assert "revised weather files" in alerts[0]["message"]

    failed = {
        "silver": {"status": "failed", "error": "Silver quality gate failed"},
        "gold": {"status": "skipped"},
    }
    assert collect_alerts(failed) == [
        {"level": "error", "stage": "silver", "message": "Silver quality gate failed"}
    ]

    quiet = {
        "silver": {"status": "success", "up_to_date": True, "report": {"quality_warnings": ["old"]}}
    }
    assert collect_alerts(quiet) == []


def test_settings_validation(monkeypatch):
    from common import config

    for name in (
        "DAT535_KEEP_RUNS",
        "DAT535_BATCH_MONTHS",
        "DAT535_YEARS",
        "DAT535_DRIVER_MEMORY",
        "DAT535_SPARK_MASTER",
        "DAT535_EXECUTOR_MEMORY",
        "DAT535_FULL_REFRESH",
        "DAT535_SHUFFLE_PARTITIONS",
    ):
        monkeypatch.delenv(name, raising=False)
    config.validate()

    good = {
        "DAT535_KEEP_RUNS": "0",
        "DAT535_BATCH_MONTHS": "6",
        "DAT535_YEARS": "2024, 2025",
        "DAT535_DRIVER_MEMORY": "2g",
        "DAT535_SPARK_MASTER": "local[4]",
        "DAT535_FULL_REFRESH": "1",
        "DAT535_EXECUTOR_MEMORY": "2g",
    }
    for name, value in good.items():
        monkeypatch.setenv(name, value)
    config.validate()
    monkeypatch.setenv("DAT535_YEARS", "auto")
    monkeypatch.setenv("DAT535_SPARK_MASTER", "spark://host:7077")
    config.validate()

    bad = {
        "DAT535_KEEP_RUNS": "abc",
        "DAT535_BATCH_MONTHS": "0",
        "DAT535_YEARS": "20x5",
        "DAT535_DRIVER_MEMORY": "2",
        "DAT535_SPARK_MASTER": "local[four]",
        "DAT535_FULL_REFRESH": "on",
        "DAT535_EXECUTOR_MEMORY": "abc",
    }
    for name, value in bad.items():
        monkeypatch.setenv(name, value)

    with pytest.raises(ValueError) as error:
        config.validate()
    for name in bad:
        assert name in str(error.value)


@pytest.mark.parametrize("years", [",,", "2024,", ",2025", "2024,,2025"])
def test_invalid_year_list(monkeypatch, years):
    from common import config

    monkeypatch.setenv("DAT535_YEARS", years)
    with pytest.raises(ValueError, match="DAT535_YEARS"):
        config.validate()


def test_has_parquet_files(tmp_path):
    from common.publish import has_parquet_files

    assert not has_parquet_files(tmp_path / "missing")
    assert not has_parquet_files(tmp_path)

    parquet = tmp_path / "part-00000.parquet"
    parquet.touch()

    assert not has_parquet_files(tmp_path)

    parquet.write_bytes(b"test data")
    assert has_parquet_files(tmp_path)

    (tmp_path / "part-00001.parquet").touch()
    assert not has_parquet_files(tmp_path)
