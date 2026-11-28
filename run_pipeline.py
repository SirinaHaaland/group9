#!/usr/bin/env python3
import argparse
import logging
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from bronze import ingest
from common import config
from common.publish import code_version, pipeline_lock, write_json
from gold import aggregate
from silver import clean
from silver.airports import add_airport_overrides, prepare_airports

config.setup_logging()
logger = logging.getLogger(__name__)


def airport_lookup(spark, bronze_airports):
    return add_airport_overrides(spark, prepare_airports(bronze_airports))


STAGES = {
    "bronze": lambda: ingest.run(
        config.raw_dir(),
        config.data_dir(),
        config.years() or None,
        config.partial_years(),
        airport_lookup,
    ),
    "silver": lambda: clean.run(config.data_dir()),
    "gold": lambda: aggregate.run(config.data_dir()),
}


def run_stages(names):
    results = {}
    start = time.time()

    settings = config.active_settings()
    logger.info(f"Data folder: {settings['data_dir']}, years: {settings['years']}")

    try:
        with pipeline_lock(config.data_dir()):
            for name in names:
                if any(r["status"] != "success" for r in results.values()):
                    logger.warning(f"Skipping {name}: previous stage failed")
                    results[name] = {"status": "skipped"}
                    continue

                logger.info(f"Stage: {name}")
                stage_start = time.time()
                try:
                    results[name] = STAGES[name]()
                except Exception as e:
                    logger.exception(f"{name} failed")
                    results[name] = {"status": "failed", "error": str(e)}
                results[name]["elapsed_time"] = time.time() - stage_start
    except RuntimeError as error:
        logger.error(str(error))
        results = {names[0]: {"status": "failed", "error": str(error), "elapsed_time": 0.0}}
        results.update({name: {"status": "skipped"} for name in names[1:]})

    total = time.time() - start

    logger.info("Summary:")
    for name, result in results.items():
        note = " - up to date" if result.get("up_to_date") else ""
        logger.info(f"  {name}: {result['status']} ({result.get('elapsed_time', 0):.2f}s){note}")
    logger.info(f"  Total time: {total:.2f}s")

    found = collect_alerts(results)
    for alert in found:
        log = logger.error if alert["level"] == "error" else logger.warning
        log(f"  Alert ({alert['stage']}): {alert['message']}")

    write_run_log(results, total, found, settings)
    return results


def collect_alerts(results):
    alerts = []

    def add(level, stage, message):
        alerts.append({"level": level, "stage": stage, "message": message})

    for stage, result in results.items():
        if result["status"] == "failed":
            add("error", stage, result.get("error", "failed"))

    bronze = results.get("bronze", {})
    for year, receipt in (bronze.get("receipts") or {}).items():
        if receipt.get("revised_months"):
            add(
                "warning",
                "bronze",
                f"{year}: changed source files for months {receipt['revised_months']}. "
                "New Bronze version ingested.",
            )
        if receipt.get("weather_revised_months"):
            add(
                "warning",
                "bronze",
                f"{year}: revised weather files for months {receipt['weather_revised_months']}. "
                "New Bronze version ingested.",
            )
        if receipt.get("recovered_months"):
            add(
                "warning",
                "bronze",
                f"{year}: recovered manifests for months {receipt['recovered_months']}",
            )
        if receipt.get("weather_missing_months"):
            add(
                "warning",
                "bronze",
                f"{year}: no weather for months {receipt['weather_missing_months']}",
            )
        if receipt.get("corrupt_records"):
            add(
                "warning",
                "bronze",
                f"{year}: {receipt['corrupt_records']} malformed lines in "
                "the source files (kept in Bronze, see the manifests)",
            )
        if len(receipt.get("schema_versions") or {}) > 1:
            add("warning", "bronze", f"{year}: the source columns changed between months")

    silver = results.get("silver", {})
    if silver.get("status") == "success" and not silver.get("up_to_date"):
        for warning in silver["report"].get("quality_warnings", []):
            add("warning", "silver", warning)

    gold = results.get("gold", {})
    if gold.get("unknown_airlines"):
        add(
            "warning",
            "gold",
            f"no name for airlines {gold['unknown_airlines']} "
            "(add them to config/reference/airlines.csv)",
        )

    return alerts


def write_run_log(results, total, alerts=(), settings=None):
    folder = config.log_dir()
    folder.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S_%fZ")

    stages = {
        name: {k: v for k, v in r.items() if k in ("status", "error", "elapsed_time", "up_to_date")}
        for name, r in results.items()
    }

    silver = results.get("silver", {})
    if silver.get("status") == "success":
        stages["silver"]["run_id"] = silver["report"]["silver_run_id"]

    gold = results.get("gold", {})
    if gold.get("status") == "success":
        stages["gold"]["run_id"] = gold["run_id"]
        stages["gold"]["silver_run_id"] = gold["silver_run_id"]

    log = {
        "finished_utc": stamp,
        "total_time": total,
        "code_version": code_version(),
        "github": {
            "run_id": os.getenv("GITHUB_RUN_ID"),
            "run_attempt": os.getenv("GITHUB_RUN_ATTEMPT"),
            "workflow": os.getenv("GITHUB_WORKFLOW"),
            "branch": os.getenv("GITHUB_REF_NAME"),
            "event": os.getenv("GITHUB_EVENT_NAME"),
        },
        "settings": settings or {},
        "stages": stages,
        "alerts": list(alerts),
    }

    write_json(folder / f"pipeline_{stamp}.json", log)
    write_json(folder / "last_run.json", log)


def main():
    parser = argparse.ArgumentParser(description="Run the DAT535 pipeline stages.")
    parser.add_argument("pipeline", choices=[*STAGES, "all"])
    args = parser.parse_args()

    try:
        config.validate()
    except ValueError as error:
        logger.error(str(error))
        return 2

    names = list(STAGES) if args.pipeline == "all" else [args.pipeline]
    results = run_stages(names)

    return 0 if all(r["status"] == "success" for r in results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
