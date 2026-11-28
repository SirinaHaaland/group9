import json
import sys
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from common import config
from silver import airports, clean, flights, weather

PERF_DIR = config.log_dir("performance")
FENCE = 3  # Tukey's outer fence: 3 x the interquartile range beyond the quartiles.


def spread(column):
    points = F.percentile_approx(column, [0.001, 0.25, 0.75, 0.99, 0.999], 10000)
    return [
        F.count(column).alias(f"{column}__values"),
        F.min(column).alias(f"{column}__min"),
        points[0].alias(f"{column}__p0_1"),
        points[1].alias(f"{column}__p25"),
        points[2].alias(f"{column}__p75"),
        points[3].alias(f"{column}__p99"),
        points[4].alias(f"{column}__p99_9"),
        F.max(column).alias(f"{column}__max"),
    ]


def observed(row, column):
    names = ["values", "min", "p0_1", "p25", "p75", "p99", "p99_9", "max"]
    return {name: row[f"{column}__{name}"] for name in names}


def add_statistical_range(data, entries):
    # Statistical ref only. Silver thresholds are unchanged.
    ranges = {}
    for column, entry in entries.items():
        low, high = entry["observed"]["p25"], entry["observed"]["p75"]
        if high > low:
            ranges[column] = (low - FENCE * (high - low), high + FENCE * (high - low))
        else:
            entry["statistical_range"] = "none, the quartiles are equal"
    if not ranges:
        return
    row = data.agg(
        *[
            count_if(~F.col(column).between(*limits)).alias(column)
            for column, limits in ranges.items()
        ]
    ).first()
    for column, limits in ranges.items():
        entries[column]["statistical_range"] = [round(limit, 2) for limit in limits]
        entries[column]["outside_statistical_range"] = row[column]


def isolated_jump(column, both_directions):
    # How far a value is above (or below) both of its neighbouring hours.
    station = Window.partitionBy("iata").orderBy("weather_hour")
    seconds = F.unix_timestamp("weather_hour")
    neighbours_close = (seconds - F.lag(seconds).over(station) <= 7200) & (
        F.lead(seconds).over(station) - seconds <= 7200
    )
    value, before, after = F.col(column), F.lag(column).over(station), F.lead(column).over(station)
    jump = F.least(value - before, value - after)
    if both_directions:
        jump = F.greatest(jump, F.least(before - value, after - value))
    # least and greatest skip nulls, so both neighbours must have a value.
    both_known = before.isNotNull() & after.isNotNull()
    return F.when(neighbours_close & both_known & (jump > 0), jump)


def jump_spread(column, limit):
    points = F.percentile_approx(column, [0.99, 0.999, 0.9999], 100000)
    return [
        F.count(column).alias(f"{column}__values"),
        points[0].alias(f"{column}__p99"),
        points[1].alias(f"{column}__p99_9"),
        points[2].alias(f"{column}__p99_99"),
        F.max(column).alias(f"{column}__max"),
        count_if(F.col(column) > limit).alias(f"{column}__above_limit"),
    ]


def observed_jumps(row, column):
    names = ["values", "p99", "p99_9", "p99_99", "max", "above_limit"]
    return {name: round(row[f"{column}__{name}"], 1) for name in names}


def count_if(condition):
    return F.coalesce(F.sum(condition.cast("long")), F.lit(0))


def main():
    spark = config.spark_session(
        "DAT535-Threshold-Profile", **{"spark.sql.session.timeZone": "UTC"}
    )
    bronze = config.data_dir() / "bronze"
    flight_periods = sorted(clean.bronze_periods(bronze))
    weather_periods = sorted(clean.bronze_periods(bronze, "weather"))
    profile = []

    # Flights: delays and distance as they are in the source.
    raw_flights = clean.read_bronze(spark, bronze, "flights", flight_periods).select(
        F.upper(F.trim("Origin")).alias("origin"),
        F.upper(F.trim("Dest")).alias("destination"),
        F.col("DepDelay").cast("double").alias("departure_delay"),
        F.col("ArrDelay").cast("double").alias("arrival_delay"),
        F.col("Distance").cast("double").alias("distance_miles"),
    )
    delay_limits = (flights.MIN_DELAY_MIN, flights.MAX_DELAY_MIN)
    row = raw_flights.agg(
        F.count("*").alias("rows"),
        *spread("departure_delay"),
        *spread("arrival_delay"),
        *spread("distance_miles"),
        count_if(~F.col("departure_delay").between(*delay_limits)).alias("departure_outside"),
        count_if(~F.col("arrival_delay").between(*delay_limits)).alias("arrival_outside"),
        count_if(F.col("distance_miles") > flights.MAX_DISTANCE_MILES).alias("distance_outside"),
    ).first()
    flight_rows = row["rows"]
    entries = {
        column: {
            "threshold": f"MIN_DELAY_MIN, MAX_DELAY_MIN ({column})",
            "value": list(delay_limits),
            "unit": "minutes",
            "observed": observed(row, column),
            "outside_threshold": row[f"{column.split('_')[0]}_outside"],
        }
        for column in ("departure_delay", "arrival_delay")
    }
    entries["distance_miles"] = {
        "threshold": "MAX_DISTANCE_MILES",
        "value": flights.MAX_DISTANCE_MILES,
        "unit": "miles",
        "observed": observed(row, "distance_miles"),
        "outside_threshold": row["distance_outside"],
    }
    add_statistical_range(raw_flights, entries)
    profile += entries.values()

    lookup = airports.add_airport_overrides(
        spark, airports.prepare_airports(spark.read.parquet(str(bronze / "airports")))
    )
    routes = raw_flights.select("origin", "destination", "distance_miles").distinct()
    difference = F.abs(F.col("distance_miles") - F.col("great_circle_miles"))
    differences = (
        airports.add_distance_check(airports.add_airports(routes, lookup))
        .withColumn("difference", difference)
        .cache()
    )
    row = differences.agg(
        F.count("*").alias("pairs"),
        *spread("difference"),
        count_if(F.col("difference") > airports.DISTANCE_TOLERANCE_MILES).alias("outside"),
    ).first()
    entries = {
        "difference": {
            "threshold": "DISTANCE_TOLERANCE_MILES",
            "value": airports.DISTANCE_TOLERANCE_MILES,
            "unit": "miles between BTS distance and great circle",
            "route_distance_pairs": row["pairs"],
            "observed": observed(row, "difference"),
            "outside_threshold": row["outside"],
        }
    }
    add_statistical_range(differences, entries)
    profile += entries.values()
    differences.unpersist()

    # Weather: every reported value, with the copies from overlapping monthly files removed.
    raw_weather = weather.parse_observations(
        clean.read_bronze(spark, bronze, "weather", weather_periods)
    ).filter(F.col("station").isNotNull() & F.col("observed_at").isNotNull())
    weather_rows = raw_weather.count()
    observations = raw_weather.drop("_source_file").dropDuplicates()
    measures = list(weather.WEATHER_PLAUSIBLE)
    row = observations.agg(
        F.count("*").alias("observations"),
        *[expression for column in measures for expression in spread(column)],
        *[
            count_if(weather.outside_plausible_range(column)).alias(f"{column}__outside")
            for column in measures
        ],
    ).first()
    distinct_observations = row["observations"]
    entries = {
        column: {
            "threshold": f"WEATHER_PLAUSIBLE[{column}]",
            "value": list(weather.WEATHER_PLAUSIBLE[column]),
            "unit": column.rsplit("_", 1)[1],
            "observed": observed(row, column),
            "outside_threshold": row[f"{column}__outside"],
        }
        for column in measures
    }
    add_statistical_range(observations, entries)
    profile += entries.values()

    # One observation per station and hour: the closest to the hour, then the later
    # report.
    hour = weather.nearest_hour(F.col("observed_at"))
    minutes_from_hour = F.abs(F.unix_timestamp("observed_at") - F.unix_timestamp(hour))
    kept = ["temperature_c", "wind_kt", "gust_kt", "visibility_miles", "weather_codes"]
    hourly = (
        weather.remove_implausible(observations)
        .groupBy(F.col("station").alias("iata"), hour.alias("weather_hour"))
        .agg(
            F.min_by(
                F.struct(*kept), F.struct(minutes_from_hour, -F.unix_timestamp("observed_at"))
            ).alias("closest")
        )
        .select("iata", "weather_hour", "closest.*")
    )

    wind_p99 = F.percentile_approx("wind_kt", 0.99, 10000)
    gust_p95 = F.percentile_approx("gust_kt", 0.95, 10000)
    visibility_p1 = F.percentile_approx("visibility_miles", 0.01, 10000)
    row = hourly.agg(
        F.count("*").alias("station_hours"),
        wind_p99.alias("wind_p99"),
        count_if(F.col("wind_kt") >= weather.STRONG_WIND_KT).alias("strong_wind"),
        F.count("gust_kt").alias("gusts"),
        gust_p95.alias("gust_p95"),
        count_if(F.col("gust_kt") >= weather.STRONG_GUST_KT).alias("strong_gust"),
        visibility_p1.alias("visibility_p1"),
        count_if(F.col("visibility_miles") < weather.LOW_VISIBILITY_MILES).alias("low_visibility"),
    ).first()
    station_hours = row["station_hours"]
    profile += [
        {
            "threshold": "STRONG_WIND_KT",
            "value": weather.STRONG_WIND_KT,
            "unit": "kt",
            "station_hours": station_hours,
            "wind_p99": row["wind_p99"],
            "hours_at_or_above": row["strong_wind"],
            "pct_of_hours": round(100 * row["strong_wind"] / station_hours, 3),
        },
        {
            "threshold": "STRONG_GUST_KT",
            "value": weather.STRONG_GUST_KT,
            "unit": "kt",
            "hours_with_a_gust": row["gusts"],
            "gust_p95": row["gust_p95"],
            "hours_at_or_above": row["strong_gust"],
            "pct_of_hours": round(100 * row["strong_gust"] / station_hours, 3),
            "pct_of_hours_with_a_gust": round(100 * row["strong_gust"] / row["gusts"], 3)
            if row["gusts"]
            else 0,
        },
        {
            "threshold": "LOW_VISIBILITY_MILES",
            "value": weather.LOW_VISIBILITY_MILES,
            "unit": "miles",
            "visibility_p1": row["visibility_p1"],
            "hours_below": row["low_visibility"],
            "pct_of_hours": round(100 * row["low_visibility"] / station_hours, 3),
        },
    ]

    before = hourly.withColumn("temperature_before", F.col("temperature_c")).withColumn(
        "wind_before", F.col("wind_kt")
    )
    row = (
        weather.remove_spikes(before)
        .agg(
            count_if(
                F.col("temperature_before").isNotNull() & F.col("temperature_c").isNull()
            ).alias("temperature"),
            count_if(F.col("wind_before").isNotNull() & F.col("wind_kt").isNull()).alias("wind"),
            count_if(F.col("wind_before") - F.col("gust_kt") > weather.WIND_OVER_GUST_KT).alias(
                "over_gust"
            ),
        )
        .first()
    )

    # Wind jumps are counted before the gust and thunderstorm exceptions.
    jumps = (
        hourly.select(
            isolated_jump("temperature_c", True).alias("temperature_jump"),
            isolated_jump("wind_kt", False).alias("wind_jump"),
        )
        .agg(
            *jump_spread("temperature_jump", weather.TEMPERATURE_SPIKE_C),
            *jump_spread("wind_jump", weather.WIND_SPIKE_KT),
        )
        .first()
    )
    profile += [
        {
            "threshold": "TEMPERATURE_SPIKE_C",
            "value": weather.TEMPERATURE_SPIKE_C,
            "unit": "C",
            "isolated_jumps": observed_jumps(jumps, "temperature_jump"),
            "hours_removed": row["temperature"],
        },
        {
            "threshold": "WIND_SPIKE_KT, WIND_OVER_GUST_KT",
            "value": [weather.WIND_SPIKE_KT, weather.WIND_OVER_GUST_KT],
            "unit": "kt",
            "isolated_jumps": observed_jumps(jumps, "wind_jump"),
            "hours_removed": row["wind"],
            "values_above_gust_limit": row["over_gust"],
        },
    ]
    spark.stop()

    result = {
        "profiled_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "source": "Bronze",
        "raw_profile": "Before cleaning",
        "hourly_profile": "After plausibility filtering and hourly deduplication",
        "statistical_method": "Q1 - 3*IQR to Q3 + 3*IQR",
        "statistical_use": "Comparison only",
        "flight_months": [flight_periods[0], flight_periods[-1], len(flight_periods)],
        "weather_months": [weather_periods[0], weather_periods[-1], len(weather_periods)],
        "flight_rows": flight_rows,
        "weather_rows": weather_rows,
        "distinct_weather_observations": distinct_observations,
        "station_hours": station_hours,
        "thresholds": profile,
    }
    PERF_DIR.mkdir(parents=True, exist_ok=True)
    (PERF_DIR / "threshold_profile.json").write_text(json.dumps(result, indent=2))

    print(f"Bronze flights {flight_periods[0]} to {flight_periods[-1]}: {flight_rows:,} rows")
    print(
        f"Bronze weather: {weather_rows:,} rows, {distinct_observations:,} distinct observations,"
        f" {station_hours:,} station hours"
    )
    for entry in profile:
        details = {k: v for k, v in entry.items() if k not in ("threshold", "value", "unit")}
        print(f"\n{entry['threshold']} = {entry['value']} ({entry['unit']})")
        for name, value in details.items():
            print(f"  {name}: {value}")
    print(f"\nSaved: {PERF_DIR / 'threshold_profile.json'}")


if __name__ == "__main__":
    main()
