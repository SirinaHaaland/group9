import json
import math
import statistics
from collections import Counter

from pyspark.sql import functions as F

from common.config import LIMITS_FILE
from common.publish import read_json
from silver.flights import DELAY_CAUSES, LATE_MINUTES


def load_limits():
    derived = read_json(LIMITS_FILE)
    if derived is None:
        # Allow the limits derivation tool to run before active limits exist.
        return None, None, {}
    return (
        derived["limits"],
        derived["min_period_rows_pct_of_median"],
        derived["evidence"],
    )


QUALITY_LIMITS, MIN_PERIOD_ROWS_PCT_OF_MEDIAN, LIMIT_EVIDENCE = load_limits()


def require_limits():
    if QUALITY_LIMITS is None:
        raise FileNotFoundError(
            f"Missing quality limits: {LIMITS_FILE}. "
            "Restore config/quality_limits.json, or run python tools/derive_limits.py --write "
            "on a published Silver run."
        )

    # Get the supported quality measures.
    measures = set(quality_gate(Counter(), {})["measures"])
    with_limit = {key.partition("_")[2] for key in QUALITY_LIMITS}
    problems = [f"no limit for {name}" for name in sorted(measures - with_limit)]

    for key, limit in {**QUALITY_LIMITS, "min_period_rows": MIN_PERIOD_ROWS_PCT_OF_MEDIAN}.items():
        kind, _, name = key.partition("_")
        if kind not in ("max", "min") or name not in measures | {"period_rows"}:
            problems.append(f"{key} is not a known limit")
        elif isinstance(limit, bool) or not isinstance(limit, int | float):
            problems.append(f"{key} is not a number")
        elif not math.isfinite(limit):
            problems.append(f"{key} is not a finite number")

    if problems:
        raise ValueError(f"Invalid quality limits in {LIMITS_FILE}: {', '.join(problems)}")


PARTITION_COUNTS = [
    "source_records",
    "duplicates_removed",
    "identity_conflicts",
    "accepted_records",
    "rejected_records",
]

WRITTEN_METRICS = [
    "enriched_records",
    "unmatched_origin_records",
    "unmatched_destination_records",
    "missing_utc",
    "scheduled_arrival_mismatches",
    "actual_departure_mismatches",
    "actual_arrival_mismatches",
    "invalid_scheduled_elapsed",
    "delayed_without_cause",
    "missing_tail_number",
    "distance_mismatches",
    "airport_ends_outside_us",
    "cancelled_without_reason",
    "missing_origin_weather",
    "missing_destination_weather",
    "scheduled_arrival_checked",
    "actual_departure_checked",
    "actual_arrival_checked",
]

FLIGHT_TOTALS = [
    "total_flights",
    "completed_flights",
    "cancelled_flights",
    "diverted_flights",
    "arrival_delayed_15_flights",
]


CHECKED_COLUMNS = {
    "FlightDate": ("flight_date", "date"),
    "Reporting_Airline": ("airline", "text"),
    "Flight_Number_Reporting_Airline": ("flight_number", "number"),
    "Origin": ("origin", "text"),
    "Dest": ("destination", "text"),
    "CRSDepTime": ("scheduled_departure", "number"),
    "DepTime": ("actual_departure", "number"),
    "DepDelay": ("departure_delay", "number"),
    "CRSArrTime": ("scheduled_arrival", "number"),
    "ArrTime": ("actual_arrival", "number"),
    "ArrDelay": ("arrival_delay", "number"),
    "Cancelled": ("cancelled", "number"),
    "Diverted": ("diverted", "number"),
    "CRSElapsedTime": ("scheduled_elapsed_min", "number"),
    "Distance": ("distance_miles", "number"),
    **{raw: (name, "number") for raw, name in DELAY_CAUSES.items()},
}


def bronze_null_counts():
    counts = []

    for raw, (_, kind) in CHECKED_COLUMNS.items():
        value = F.trim(F.col(raw))
        missing = F.col(raw).isNull() | (value == "")
        counts.append(F.sum(missing.cast("int")).alias(f"{raw}__missing"))

        if kind != "text":
            parsed = F.to_date(value) if kind == "date" else value.cast("double")
            counts.append(
                F.sum((~missing & parsed.isNull()).cast("int")).alias(f"{raw}__unparseable")
            )

    return counts


def silver_null_counts():
    return [
        F.sum(F.col(silver).isNull().cast("int")).alias(f"{silver}__missing")
        for silver, _ in CHECKED_COLUMNS.values()
    ]


def column_quality(bronze_counts, silver_counts):
    return {
        raw: {
            "silver_column": silver,
            "bronze_missing": bronze_counts[f"{raw}__missing"],
            "bronze_unparseable": bronze_counts.get(f"{raw}__unparseable", 0),
            "silver_missing": silver_counts[f"{silver}__missing"],
        }
        for raw, (silver, _) in CHECKED_COLUMNS.items()
    }


def percent(count, total):
    return 100 * count / total if total else 0.0


def quality_gate(report, limits):
    measures = {
        "rejected_pct": percent(report["rejected_records"], report["source_records"]),
        "unmatched_airport_pct": percent(
            report["unmatched_origin_records"] + report["unmatched_destination_records"],
            2 * report["accepted_records"],
        ),
        "time_mismatch_pct": percent(
            report["scheduled_arrival_mismatches"]
            + report["actual_departure_mismatches"]
            + report["actual_arrival_mismatches"],
            report["scheduled_arrival_checked"]
            + report["actual_departure_checked"]
            + report["actual_arrival_checked"],
        ),
        "identity_conflicts": report["identity_conflicts"],
        "missing_utc": report["missing_utc"],
        "time_check_coverage_pct": percent(
            report["scheduled_arrival_checked"], report["accepted_records"]
        ),
        "missing_weather_pct": percent(
            report["missing_origin_weather"] + report["missing_destination_weather"],
            2 * report["accepted_records"],
        ),
    }

    failures = []

    for key, limit in limits.items():
        kind, name = key.split("_", 1)
        value = measures[name]

        if kind == "max" and value > limit:
            failures.append(f"{name}={value:.4f} > {limit}")
        elif kind == "min" and value < limit:
            failures.append(f"{name}={value:.4f} < {limit}")

    if report["source_records"] == 0:
        failures.append("no source records")

    return {
        "status": "FAIL" if failures else "PASS",
        "measures": measures,
        "limits": limits,
        "failures": failures,
    }


def volume_failures(partitions, processed, min_pct=MIN_PERIOD_ROWS_PCT_OF_MEDIAN):
    failures = []

    for period in processed:
        others = [p["source_records"] for name, p in partitions.items() if name != period]
        if len(others) < 3:
            continue

        median = statistics.median(others)
        rows = partitions[period]["source_records"]

        if rows < median * min_pct / 100:
            failures.append(
                f"{period} has {rows:,} rows, less than {min_pct}% "
                f"of the median month ({median:,.0f})"
            )

    return failures


def quality_warnings(partitions, processed, evidence=None):
    evidence = LIMIT_EVIDENCE if evidence is None else evidence
    warnings = []

    # Warn when new data exceeds historical observations, even if it passes the gate.
    for period in processed:
        month_report = combine_partitions([partitions[period]])
        measures = quality_gate(month_report, QUALITY_LIMITS)["measures"]

        for name in ("rejected_pct", "time_mismatch_pct", "missing_weather_pct"):
            worst = evidence.get(name, {}).get("max")
            if worst is not None and measures[name] > worst:
                warnings.append(
                    f"{period}: {name} is {measures[name]:.4f}, "
                    f"above historical maximum ({worst:.4f})"
                )

        lowest = evidence.get("time_check_coverage_pct", {}).get("min")
        if lowest is not None and measures["time_check_coverage_pct"] < lowest:
            warnings.append(
                f"{period}: time_check_coverage_pct is "
                f"{measures['time_check_coverage_pct']:.6f}, below historical "
                f"minimum ({lowest:.6f})"
            )

        rows = evidence.get("rows_pct_of_median", {})
        if rows.get("median_rows"):
            share = 100 * partitions[period]["source_records"] / rows["median_rows"]
            if share < rows["min"]:
                warnings.append(
                    f"{period}: {partitions[period]['source_records']:,} rows is "
                    f"{share:.0f} % of the median month, the historical minimum "
                    f"is {rows['min']:.0f} %"
                )

    return warnings


COUNTED_PER_MONTH = ("airports", "stations")


def combine_partitions(parts):
    parts = list(parts)
    report = {key: sum(p[key] for p in parts) for key in PARTITION_COUNTS}

    reasons = Counter()
    bronze = Counter()
    silver = Counter()
    weather = Counter()

    for p in parts:
        reasons.update(p["rejection_reasons"])
        bronze.update(p["column_counts"]["bronze"])
        silver.update(p["column_counts"]["silver"])
        for key, value in p["weather"].items():
            if key not in COUNTED_PER_MONTH:
                weather[key] += value

    report["rejection_reasons"] = dict(reasons)
    for name in WRITTEN_METRICS:
        report[name] = sum(p["metrics"][name] for p in parts)
    report["flight_totals"] = {
        name: sum(p["flight_totals"][name] for p in parts) for name in FLIGHT_TOTALS
    }
    report["weather"] = dict(weather)
    report["before_after"] = column_quality(bronze, silver)
    return report


def check_quality(partitions, processed, reused):
    require_limits()
    totals = combine_partitions(partitions.values())
    gate = quality_gate(totals, QUALITY_LIMITS)

    if processed and reused:
        new_data = combine_partitions(partitions[p] for p in processed)
        gate["new_data_measures"] = quality_gate(new_data, QUALITY_LIMITS)["measures"]

    # Check new months individually so failures cannot be hidden by the overall average.
    for period in processed:
        month_report = combine_partitions([partitions[period]])
        month_gate = quality_gate(month_report, QUALITY_LIMITS)
        gate["failures"] += [f"{period}: {failure}" for failure in month_gate["failures"]]

    gate["failures"] += volume_failures(partitions, processed)
    gate["status"] = "FAIL" if gate["failures"] else "PASS"

    return totals, gate


def enrichment_details(flights):
    ends = [
        flights.select(
            "year",
            "month",
            F.col(role).alias("airport"),
            F.lit(role).alias("role"),
            F.col(f"{role}_airport_name").isNull().alias("unmatched"),
            F.col(f"{role}_weather").isNull().alias("missing_weather"),
        )
        for role in ("origin", "destination")
    ]

    rows = (
        ends[0]
        .unionByName(ends[1])
        .filter(F.col("unmatched") | F.col("missing_weather"))
        .groupBy("year", "month", "airport", "role")
        .agg(
            F.sum(F.col("unmatched").cast("int")).alias("unmatched"),
            F.sum(F.col("missing_weather").cast("int")).alias("missing_weather"),
        )
        .orderBy("year", "month", "airport", "role")
        .collect()
    )

    details = {}
    for row in rows:
        period = f"{row['year']}-{row['month']:02d}"
        details.setdefault(period, []).append(
            {
                "airport": row["airport"],
                "role": row["role"],
                "unmatched": row["unmatched"],
                "missing_weather": row["missing_weather"],
            }
        )

    return details


def silver_metrics(flights):
    def count_if(condition):
        return F.coalesce(F.sum(condition.cast("int")), F.lit(0))

    completed = F.col("flight_status") == "completed"
    late = completed & (F.col("arrival_delay") >= LATE_MINUTES)

    rows = (
        flights.groupBy("year", "month")
        .agg(
            *silver_null_counts(),
            F.count("*").alias("enriched_records"),
            count_if(F.col("origin_airport_name").isNull()).alias("unmatched_origin_records"),
            count_if(F.col("destination_airport_name").isNull()).alias(
                "unmatched_destination_records"
            ),
            count_if(F.col("scheduled_departure_utc").isNull()).alias("missing_utc"),
            count_if(~F.col("scheduled_arrival_consistent")).alias("scheduled_arrival_mismatches"),
            count_if(~F.col("actual_departure_consistent")).alias("actual_departure_mismatches"),
            count_if(~F.col("actual_arrival_consistent")).alias("actual_arrival_mismatches"),
            count_if(
                F.col("scheduled_elapsed_min").isNull() | (F.col("scheduled_elapsed_min") <= 0)
            ).alias("invalid_scheduled_elapsed"),
            count_if(late & F.col("carrier_delay").isNull()).alias("delayed_without_cause"),
            count_if(F.col("tail_number").isNull()).alias("missing_tail_number"),
            count_if(~F.col("distance_consistent")).alias("distance_mismatches"),
            (
                count_if(F.col("origin_country") != "United States")
                + count_if(F.col("destination_country") != "United States")
            ).alias("airport_ends_outside_us"),
            count_if(
                (F.col("flight_status") == "cancelled") & F.col("cancellation_reason").isNull()
            ).alias("cancelled_without_reason"),
            count_if(F.col("origin_weather").isNull()).alias("missing_origin_weather"),
            count_if(F.col("destination_weather").isNull()).alias("missing_destination_weather"),
            F.count("scheduled_arrival_consistent").alias("scheduled_arrival_checked"),
            F.count("actual_departure_consistent").alias("actual_departure_checked"),
            F.count("actual_arrival_consistent").alias("actual_arrival_checked"),
            F.count("*").alias("total_flights"),
            count_if(completed).alias("completed_flights"),
            count_if(F.col("flight_status") == "cancelled").alias("cancelled_flights"),
            count_if(F.col("flight_status") == "diverted").alias("diverted_flights"),
            count_if(late).alias("arrival_delayed_15_flights"),
        )
        .collect()
    )

    return {f"{row['year']}-{row['month']:02d}": row.asDict() for row in rows}


def save_history(path, report):
    gate = report["quality_gate"]
    entry = {
        "created_utc": report["created_utc"],
        "silver_run_id": report["silver_run_id"],
        "code_version": report["code_version"],
        "gate_status": gate["status"],
        "failures": gate["failures"],
        "warnings": len(report["quality_warnings"]),
        "processed_periods": len(report["processed_periods"]),
        "reused_periods": len(report["reused_periods"]),
        "source_records": report["source_records"],
        "accepted_records": report["accepted_records"],
        "rejected_records": report["rejected_records"],
        "duplicates_removed": report["duplicates_removed"],
        **gate["measures"],
    }

    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("a") as f:
        f.write(json.dumps(entry) + "\n")
