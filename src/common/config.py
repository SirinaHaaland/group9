import logging
import os
import re
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

AIRPORT_OVERRIDES = ROOT / "config" / "reference" / "airport_overrides.csv"
AIRLINE_NAMES = ROOT / "config" / "reference" / "airlines.csv"
WEATHER_STATIONS = ROOT / "config" / "reference" / "weather_stations.csv"
LIMITS_FILE = ROOT / "config" / "quality_limits.json"


# Allow three months for BTS publication.
BTS_PUBLICATION_LAG_MONTHS = 3


def setting(name, default=None):
    value = (os.getenv(name) or "").strip()
    return value or default


def switched_on(name):
    return setting(name, "").lower() in ("1", "true", "yes")


def data_dir():
    return Path(setting("DAT535_OUTPUT_DIR") or ROOT / "data")


def raw_dir():
    return Path(setting("DAT535_RAW_DIR") or ROOT / "data" / "raw")


def log_dir(kind="pipeline"):
    output = setting("DAT535_OUTPUT_DIR")
    if not output:
        return ROOT / "logs" / kind
    return Path(output) / "logs" if kind == "pipeline" else Path(output) / "logs" / kind


def parse_years(value, today=None):
    value = (value or "").strip()

    if value.lower() == "auto":
        year = (today or datetime.now(UTC)).year
        return [year - 1, year]

    return [int(year) for year in value.split(",") if year.strip()]


def years():
    return parse_years(setting("DAT535_YEARS"))


def partial_years(today=None):
    configured = setting("DAT535_PARTIAL_YEARS")
    if configured:
        return parse_years(configured, today)

    # Allow incomplete years during the BTS publication lag.
    today = today or datetime.now(UTC)
    if today.month <= BTS_PUBLICATION_LAG_MONTHS:
        return [today.year - 1, today.year]
    return [today.year]


def full_refresh():
    return switched_on("DAT535_FULL_REFRESH")


def verify_checksums():
    return switched_on("DAT535_VERIFY_CHECKSUMS")


def keep_runs():
    return int(setting("DAT535_KEEP_RUNS", "3"))


def batch_months():
    return int(setting("DAT535_BATCH_MONTHS", "6"))


def spark_settings():
    return {
        "spark.master": setting("DAT535_SPARK_MASTER", "local[*]"),
        "spark.driver.memory": setting("DAT535_DRIVER_MEMORY", "2g"),
        "spark.executor.memory": setting("DAT535_EXECUTOR_MEMORY", "1g"),
        "spark.sql.shuffle.partitions": setting("DAT535_SHUFFLE_PARTITIONS", "16"),
    }


def validate():
    problems = []

    def check(name, is_valid, expected):
        value = setting(name)
        if value is not None and not is_valid(value):
            problems.append(f"{name}={value!r}: expected {expected}")

    def whole_number(lowest):
        return lambda value: value.isdigit() and int(value) >= lowest

    def years(value):
        return value.lower() == "auto" or all(
            re.fullmatch(r"(19|20)\d\d", year.strip()) for year in value.split(",")
        )

    for name in ("DAT535_FULL_REFRESH", "DAT535_VERIFY_CHECKSUMS"):
        check(name, lambda v: v.lower() in ("1", "true", "yes", "0", "false", "no"), "1 or 0")
    check("DAT535_YEARS", years, "years like 2024,2025 or auto")
    check("DAT535_PARTIAL_YEARS", years, "years like 2025 or auto")
    check("DAT535_KEEP_RUNS", whole_number(0), "a whole number, 0 or more")
    check("DAT535_BATCH_MONTHS", whole_number(1), "a positive integer")
    check("DAT535_SHUFFLE_PARTITIONS", whole_number(1), "a positive integer")
    for name in ("DAT535_DRIVER_MEMORY", "DAT535_EXECUTOR_MEMORY"):
        check(
            name,
            lambda v: re.fullmatch(r"[1-9]\d*[mMgG]", v),
            "a size like 2g or 512m",
        )
    check(
        "DAT535_SPARK_MASTER",
        lambda v: re.fullmatch(r"local(\[(\*|[1-9]\d*)\])?|spark://\S+", v),
        "local[*], local[4] or spark://host:7077",
    )

    if problems:
        raise ValueError("Invalid settings:\n  " + "\n  ".join(problems))


def active_settings():
    return {
        "data_dir": str(data_dir()),
        "raw_dir": str(raw_dir()),
        "years": years() or "local files only",
        "partial_years": partial_years(),
        "full_refresh": full_refresh(),
        "verify_checksums": verify_checksums(),
        "keep_runs": keep_runs(),
        "batch_months": batch_months(),
        **spark_settings(),
    }


def setup_logging():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")


def spark_session(app_name, **settings):
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName(app_name)
    # Disable console progress bars to keep pipeline logs readable.
    quiet = {"spark.ui.showConsoleProgress": "false"}
    for key, value in {**spark_settings(), **quiet, **settings}.items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
