import logging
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
    prune_runs,
    publish_run,
    published_manifest,
    read_json,
    write_json,
)
from gold.tables import build_gold_tables, performance_metrics

logger = logging.getLogger(__name__)


BASE_TABLES = {
    "airline_month": ["year", "month", "airline"],
    "airport_month": ["year", "month", "origin", "origin_airport_name"],
    "weekday_hour_month": ["year", "month", "day_of_week", "departure_hour"],
    "daily": ["year", "month", "flight_date"],
    "weather_month": ["year", "month", "origin", "origin_airport_name", "origin_weather"],
    "weather_ends_month": ["year", "month", "origin_weather", "destination_weather"],
}

WITH_CAUSES = {"airline_month", "weather_month", "weather_ends_month"}

NO_WEATHER = "no weather data"

TOTALS = [
    "total_flights",
    "completed_flights",
    "cancelled_flights",
    "diverted_flights",
    "arrival_delayed_15_flights",
]


def validate_gold(df, expected, name):
    group_columns = df.columns[: df.columns.index("total_flights")]
    # Every Gold table must preserve the five flight totals from Silver.
    actual = (
        df.agg(
            *[F.sum(F.col(metric)).alias(metric) for metric in TOTALS],
            F.count("*").alias("_rows"),
            F.countDistinct(F.struct(*group_columns)).alias("_groups"),
        )
        .first()
        .asDict()
    )
    rows, groups = actual.pop("_rows"), actual.pop("_groups")
    if rows != groups:
        raise RuntimeError(
            f"Duplicate groups in {name}: {rows} rows, {groups} groups ({', '.join(group_columns)})"
        )

    for metric, value in expected.items():
        if metric in TOTALS and actual[metric] != value:
            raise RuntimeError(f"{name}: {metric} mismatch: expected {value}, got {actual[metric]}")

    completed = F.col("completed_flights")
    delay_rate = F.col("arrival_delay_rate_pct")
    cancellation_rate = F.col("cancellation_rate_pct")

    broken_rules = {
        "total_flights is not completed + cancelled + diverted": ~(
            F.col("total_flights")
            == completed + F.col("cancelled_flights") + F.col("diverted_flights")
        ),
        # Null rates need an explicit check.
        "cancellation_rate_pct is missing or not between 0 and 100": (
            cancellation_rate.isNull() | ~cancellation_rate.between(0, 100)
        ),
        "arrival_delay_rate_pct is missing or not between 0 and 100": (completed > 0)
        & (delay_rate.isNull() | ~delay_rate.between(0, 100)),
        "arrival_delay_rate_pct set with no completed flights": (completed == 0)
        & delay_rate.isNotNull(),
        "arrival_delayed_15_flights is higher than completed_flights": (
            F.col("arrival_delayed_15_flights") > completed
        ),
        # Check rates against their counts.
        "arrival_delay_rate_pct does not match counts": (completed > 0)
        & (
            F.abs(delay_rate - F.round(F.col("arrival_delayed_15_flights") / completed * 100, 2))
            > 0.001
        ),
        "cancellation_rate_pct does not match counts": (F.col("total_flights") > 0)
        & (
            F.abs(
                cancellation_rate
                - F.round(F.col("cancelled_flights") / F.col("total_flights") * 100, 2)
            )
            > 0.001
        ),
    }
    # Check null and negative counts separately because null comparisons do not pass filters.
    for count in TOTALS:
        broken_rules[f"{count} is missing or negative"] = F.col(count).isNull() | (F.col(count) < 0)

    any_rule_broken = F.lit(False)
    for condition in broken_rules.values():
        any_rule_broken = any_rule_broken | condition

    invalid = df.filter(any_rule_broken).count()
    if invalid:
        raise RuntimeError(
            f"{name}: {invalid} invalid aggregate rows\n{invalid_examples(df, broken_rules)}"
        )

    return actual


def invalid_examples(df, broken_rules, limit=5):
    group_columns = df.columns[: df.columns.index("total_flights")]
    broken = F.concat_ws(
        " | ", *[F.when(condition, F.lit(rule)) for rule, condition in broken_rules.items()]
    )
    rows = (
        df.select(*group_columns, broken.alias("broken"))
        .filter(F.col("broken") != "")
        .orderBy(*group_columns)
        .limit(limit)
        .collect()
    )
    return "\n".join(
        f"  {', '.join(str(row[c]) for c in group_columns)}: {row['broken']}" for row in rows
    )


def load_silver_report(silver):
    run_dir = current_run(silver)
    report = read_json(run_dir / "quality_report.json")

    if report is None:
        raise RuntimeError(f"Missing Silver quality report: {run_dir.name}")

    if report.get("quality_gate", {}).get("status") != "PASS":
        raise RuntimeError(f"Silver quality gate failed: {run_dir.name}")

    if report.get("silver_run_id") != run_dir.name:
        raise RuntimeError(
            f"Silver report belongs to run {report.get('silver_run_id')}, "
            f"not the published run {run_dir.name}"
        )

    return run_dir, report


def check_silver_run_id(flights, expected):
    # Verify that each month contains data from its recorded Silver run.
    found = {}
    for row in flights.select("year", "month", "_silver_run_id").distinct().collect():
        period = f"{row['year']}-{row['month']:02d}"
        found.setdefault(period, []).append(row["_silver_run_id"])

    wrong = {period: runs for period, runs in found.items() if runs != [expected.get(period)]}

    if wrong:
        raise RuntimeError(f"Unexpected Silver run IDs: {wrong}")


def gold_outputs_present(run_dir, manifest):
    expected = {
        "airline_performance",
        "reported_reasons",
        "airport_performance",
        "weekday_hour_performance",
        "daily_trends",
        "weather_at_origin",
        "weather_origin_destination",
    }

    datasets = manifest.get("datasets", {})

    return set(datasets) == expected and all(has_parquet_files(run_dir / name) for name in expected)


def run(data_dir=None):
    data_dir = Path(data_dir or config.data_dir())
    silver = data_dir / "silver"
    gold = data_dir / "gold"
    start_time = time.time()

    silver_run, report = load_silver_report(silver)
    silver_run_id = silver_run.name
    silver_parts = report["partitions"]
    source_runs = {period: part["source_run"] for period, part in silver_parts.items()}

    expected = {
        metric: sum(part["flight_totals"][metric] for part in silver_parts.values())
        for metric in TOTALS
    }

    gold_dir = Path(__file__).resolve().parent
    gold_fingerprint = fingerprint(
        *sorted(gold_dir.glob("*.py")),
        config.AIRLINE_NAMES,
    )
    previous = None if config.full_refresh() else published_manifest(gold, "manifest.json")
    # Gold is rebuilt when Silver, the aggregation code or the airline names have changed.
    if (
        previous
        and previous.get("fingerprint") == gold_fingerprint
        and previous.get("silver_run_id") == silver_run_id
        and gold_outputs_present(current_run(gold), previous)
    ):
        logger.info(f"Gold is up to date (run {previous['run_id']}).")
        return {
            "status": "success",
            "up_to_date": True,
            "run_id": previous["run_id"],
            "silver_run_id": silver_run_id,
            "datasets": previous["datasets"],
            "elapsed_time": time.time() - start_time,
        }

    logger.info(f"Gold: aggregating {len(source_runs)} months")

    spark = spark_session("DAT535-Gold")
    cached = []

    try:
        flights = (
            spark.read.parquet(str(silver_run / "flights"))
            .withColumn("origin_weather", F.coalesce(F.col("origin_weather"), F.lit(NO_WEATHER)))
            .withColumn(
                "destination_weather", F.coalesce(F.col("destination_weather"), F.lit(NO_WEATHER))
            )
        )
        check_silver_run_id(flights, source_runs)

        base = {
            name: performance_metrics(flights, columns, causes=(name in WITH_CAUSES)).cache()
            for name, columns in BASE_TABLES.items()
        }
        cached += list(base.values())

        airline_names = (
            spark.read.option("header", True)
            .csv(str(config.AIRLINE_NAMES))
            .select(
                F.upper(F.trim("airline")).alias("airline"),
                F.trim("airline_name").alias("airline_name"),
            )
        )

        datasets = {name: df.cache() for name, df in build_gold_tables(base, airline_names).items()}
        cached += list(datasets.values())

        for name, df in datasets.items():
            validate_gold(df, expected, name)

        airlines = base["airline_month"].select("airline").distinct()
        without_name = airlines.join(airline_names, "airline", "left_anti").collect()
        unknown_airlines = sorted(row["airline"] for row in without_name)
        if unknown_airlines:
            logger.warning(
                f"Missing airline names: {unknown_airlines} (add to {config.AIRLINE_NAMES.name})"
            )

        run_id = str(uuid.uuid4())
        run_dir = gold / "runs" / run_id
        run_dir.mkdir(parents=True, exist_ok=False)

        outputs = {}

        for name, df in datasets.items():
            output = run_dir / name

            df.coalesce(1).write.mode("errorifexists").parquet(str(output))

            written_table = spark.read.parquet(str(output))
            actual = validate_gold(written_table, expected, name)

            outputs[name] = {
                "path": name,
                "aggregate_rows": written_table.count(),
                "metrics": actual,
            }

            logger.info(
                f"Gold {name}: {outputs[name]['aggregate_rows']:,} rows, totals equal Silver"
            )

        manifest = {
            "run_id": run_id,
            "silver_run_id": silver_run_id,
            "fingerprint": gold_fingerprint,
            "code_version": code_version(),
            "created_utc": datetime.now(UTC).isoformat(),
            "unknown_airlines": unknown_airlines,
            "source_metrics": expected,
            "datasets": outputs,
        }

        write_json(run_dir / "manifest.json", manifest)
        publish_run(
            gold,
            run_id,
            "manifest.json",
            silver_run_id=silver_run_id,
            code_version=manifest["code_version"],
        )
        prune_runs(gold, config.keep_runs())

        logger.info(f"Gold run published: {run_id} (from Silver run {silver_run_id})")

    finally:
        for df in cached:
            df.unpersist()
        spark.stop()

    return {
        "status": "success",
        "up_to_date": False,
        "run_id": run_id,
        "silver_run_id": silver_run_id,
        "datasets": outputs,
        "unknown_airlines": unknown_airlines,
        "elapsed_time": time.time() - start_time,
    }
