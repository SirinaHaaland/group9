import math
import statistics
import sys
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from common import config
from common.publish import current_run, read_json, write_json
from silver import quality

LIMIT_MARGIN = 5  # Allow 5 x the worst month seen.
LIMIT_FLOOR_PCT = 0.01  # But never less than 0.01 % (about 60 flights a month).
VOLUME_MARGIN = 0.75  # A month may be 25 % smaller than the smallest month seen.

DATA_DIR = config.data_dir()

MUST_BE_ZERO = ["unmatched_airport_pct", "identity_conflicts", "missing_utc"]


def round_up(value, digits=2):
    factor = 10**digits
    # Avoid rounding up due to floating-point error.
    return math.ceil(value * factor - 1e-9) / factor


def monthly_measures(report):
    months = {}
    for period, part in report["partitions"].items():
        month_report = quality.combine_partitions([part])
        # Only the measures are needed here, so no limits are checked.
        measures = quality.quality_gate(month_report, {})["measures"]
        months[period] = {"rows": part["source_records"], **measures}
    return months


def derive(months):
    def values(name):
        return {period: m[name] for period, m in months.items()}

    def evidence(name, worst=max):
        by_month = values(name)
        lowest, highest = min(by_month.values()), max(by_month.values())
        extreme = worst(by_month.values())
        worst_month = next(p for p, v in by_month.items() if v == extreme)
        return {
            "min": lowest,
            "median": statistics.median(by_month.values()),
            "max": highest,
            # No worst month when all values are equal.
            "worst_month": None if lowest == highest else worst_month,
        }

    limits, proof = {}, {}

    for name in ["rejected_pct", "time_mismatch_pct", "missing_weather_pct"]:
        proof[name] = evidence(name)
        limits[f"max_{name}"] = max(round_up(LIMIT_MARGIN * proof[name]["max"]), LIMIT_FLOOR_PCT)

    for name in MUST_BE_ZERO:
        proof[name] = evidence(name)
        limits[f"max_{name}"] = 0

    proof["time_check_coverage_pct"] = evidence("time_check_coverage_pct", worst=min)
    shortfall = 100 - proof["time_check_coverage_pct"]["min"]
    limits["min_time_check_coverage_pct"] = round(
        100 - max(round_up(LIMIT_MARGIN * shortfall), LIMIT_FLOOR_PCT), 2
    )

    rows = values("rows")
    median = statistics.median(rows.values())
    smallest = min(rows, key=rows.get)
    proof["rows_pct_of_median"] = {
        "min": round(100 * rows[smallest] / median, 1),
        "median_rows": median,
        "worst_month": smallest,
    }

    return {
        "derived_utc": datetime.now(UTC).isoformat(),
        "method": "5x worst monthly value, minimum 0.01%. Zero-tolerance checks remain 0. "
        "Minimum volume is 75% of the smallest observed month.",
        "months": len(months),
        "first_month": min(months),
        "last_month": max(months),
        "limits": limits,
        "min_period_rows_pct_of_median": math.floor(
            VOLUME_MARGIN * proof["rows_pct_of_median"]["min"]
        ),
        "evidence": proof,
    }


def main():
    current = read_json(config.LIMITS_FILE) or {}
    report = read_json(current_run(DATA_DIR / "silver") / "quality_report.json")
    result = derive(monthly_measures(report))

    print(
        f"Derived from {result['months']} months ({result['first_month']} to {result['last_month']}):"
    )
    print(f"  {'limit':32s} {'derived':>8}   current")
    for key, value in result["limits"].items():
        print(f"  {key:32s} {value:>8}   {current.get('limits', {}).get(key, 'not set')}")
    key = "min_period_rows_pct_of_median"
    print(f"  {key:32s} {result[key]:>8}   {current.get(key, 'not set')}")

    same_in_every_month = [
        name
        for name, proof in result["evidence"].items()
        if "max" in proof and proof["min"] == proof["max"]
    ]
    print(f"No variation across months: {', '.join(same_in_every_month)}")

    if "--write" in sys.argv:
        write_json(config.LIMITS_FILE, result)
        print(f"Saved: {config.LIMITS_FILE}")


if __name__ == "__main__":
    main()
