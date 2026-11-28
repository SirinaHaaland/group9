from pyspark.sql import Window
from pyspark.sql import functions as F

from silver.flights import source_period

# Measurements outside these ranges become null rather than rejecting the observation.
WEATHER_PLAUSIBLE = {
    "temperature_c": (-60, 52),
    "dew_point_c": (-70, 40),  # Observed min: -98 C.
    "wind_kt": (0, 100),  # Observed P99.9: 29 kt.
    "gust_kt": (0, 130),
    "visibility_miles": (0, 100),  # Observed max: 34005 miles.
    "precip_in": (0, 15),  # Observed max: 4.2 in.
}

# The counts are from tools/profile_thresholds.py on 2023 to 2025.
TEMPERATURE_SPIKE_C = 10  # 81 hourly values removed.
WIND_SPIKE_KT = 30  # 166 wind values removed by the two wind rules together.
WIND_OVER_GUST_KT = 10  # 53 flagged values, overlapping with the wind spike check

STRONG_WIND_KT = 25  # Observed wind P99: 21 kt.
STRONG_GUST_KT = 35  # Observed gust P95: 34 kt.
LOW_VISIBILITY_MILES = 1

FLIGHT_WEATHER = ["temperature_c", "wind_kt", "visibility_miles", "precip_in", "weather_condition"]
CONDITIONS = ["fair", "rain", "strong wind", "fog or low visibility", "snow or ice", "thunderstorm"]


def nearest_hour(timestamp):
    return F.date_trunc("hour", timestamp + F.expr("INTERVAL 30 MINUTES"))


def non_empty_text(column):
    value = F.trim(F.col(column))
    return F.when(value != "", value)


def fahrenheit_to_celsius(column):
    return F.round((F.col(column).cast("double") - 32) * 5 / 9, 1)


def parse_observations(bronze_weather):
    return bronze_weather.select(
        F.upper(non_empty_text("station")).alias("station"),
        F.to_timestamp(non_empty_text("valid"), "yyyy-MM-dd HH:mm").alias("observed_at"),
        fahrenheit_to_celsius("tmpf").alias("temperature_c"),
        fahrenheit_to_celsius("dwpf").alias("dew_point_c"),
        F.col("sknt").cast("double").alias("wind_kt"),
        F.col("gust").cast("double").alias("gust_kt"),
        F.col("vsby").cast("double").alias("visibility_miles"),
        F.col("p01i").cast("double").alias("precip_in"),
        non_empty_text("wxcodes").alias("weather_codes"),
        non_empty_text("skyc1").alias("sky_cover"),
        F.col("_source_file"),
    )


def outside_plausible_range(column):
    low, high = WEATHER_PLAUSIBLE[column]
    return F.col(column).isNotNull() & ~F.col(column).between(low, high)


def remove_implausible(observations):
    for column in WEATHER_PLAUSIBLE:
        observations = observations.withColumn(
            column, F.when(~outside_plausible_range(column), F.col(column))
        )
    return observations


def weather_condition():
    codes = F.coalesce(F.col("weather_codes"), F.lit(""))
    insufficient_observation = F.col("visibility_miles").isNull() & F.col("wind_kt").isNull()

    return (
        F.when(codes.rlike("TS"), "thunderstorm")
        .when(codes.rlike("SN|FZ|PL|IC|GS|SG"), "snow or ice")
        .when(
            (F.col("visibility_miles") < LOW_VISIBILITY_MILES) | codes.rlike("FG"),
            "fog or low visibility",
        )
        .when(codes.rlike("RA|DZ") | (F.col("precip_in") > 0), "rain")
        .when(
            (F.col("wind_kt") >= STRONG_WIND_KT) | (F.col("gust_kt") >= STRONG_GUST_KT),
            "strong wind",
        )
        .when(insufficient_observation, None)
        .otherwise("fair")
    )


def station_airports(airports):
    return (
        airports.filter(F.col("weather_station").isNotNull())
        .select(F.col("weather_station").alias("station"), "iata")
        .distinct()
    )


def observation_quality(observations, airports):
    known = (
        station_airports(airports).select("station").distinct().withColumn("_known", F.lit(True))
    )

    def count_if(condition):
        return F.coalesce(F.sum(condition.cast("int")), F.lit(0))

    implausible_values = sum(
        count_if(outside_plausible_range(column)) for column in WEATHER_PLAUSIBLE
    )

    rows = (
        observations.join(F.broadcast(known), "station", "left")
        .groupBy(source_period().alias("period"))
        .agg(
            F.count("*").alias("observations"),
            F.countDistinct("station").alias("stations"),
            count_if(F.col("observed_at").isNull()).alias("unreadable_time"),
            count_if(F.col("_known").isNull()).alias("unknown_station"),
            implausible_values.alias("implausible_values"),
        )
        .collect()
    )
    counts = {}
    for row in rows:
        values = row.asDict()
        period = values.pop("period")
        counts[period] = values
    return counts


def hourly_weather(observations, airports):
    cleaned = (
        remove_implausible(observations)
        .filter(F.col("observed_at").isNotNull())
        .join(F.broadcast(station_airports(airports)), "station")  # Unknown stations drop out.
        .withColumn("weather_hour", nearest_hour(F.col("observed_at")))
    )

    minutes_from_hour = F.abs(F.unix_timestamp("observed_at") - F.unix_timestamp("weather_hour"))
    observation_fields = [
        "station",
        "observed_at",
        *WEATHER_PLAUSIBLE,
        "weather_codes",
        "sky_cover",
    ]

    from_another_month = source_period() != F.date_format("weather_hour", "yyyy-MM")
    preference = F.struct(
        from_another_month,
        minutes_from_hour,
        -F.unix_timestamp("observed_at"),
        F.to_json(F.struct(*observation_fields)),
    )

    selected_observations = (
        cleaned.groupBy("iata", "weather_hour")
        .agg(
            F.min_by(F.struct(*observation_fields), preference).alias("closest"),
            F.size(F.collect_set("observed_at")).cast("long").alias("observations_in_hour"),
        )
        .select("iata", "weather_hour", "closest.*", "observations_in_hour")
    )

    return fill_single_gaps(
        remove_spikes(selected_observations)
        .withColumn("weather_condition", weather_condition())
        .withColumn("hours_from_observation", F.lit(0))
    )


def remove_spikes(hourly):
    station = Window.partitionBy("iata").orderBy("weather_hour")
    seconds = F.unix_timestamp("weather_hour")
    neighbours_close = (seconds - F.lag(seconds).over(station) <= 7200) & (
        F.lead(seconds).over(station) - seconds <= 7200
    )

    def beyond_both(column, limit, both_directions):
        value = F.col(column)
        before, after = F.lag(column).over(station), F.lead(column).over(station)
        above = (value - before > limit) & (value - after > limit)
        below = (before - value > limit) & (after - value > limit)
        return neighbours_close & (above | below if both_directions else above)

    codes = F.coalesce(F.col("weather_codes"), F.lit(""))
    unsupported_by_gust_or_storm = (
        F.col("gust_kt").isNull() | (F.col("gust_kt") < F.col("wind_kt"))
    ) & ~codes.rlike("TS|SQ")

    def false_if_null(condition):
        return F.coalesce(condition, F.lit(False))

    flagged = hourly.withColumn(
        "_temperature", false_if_null(beyond_both("temperature_c", TEMPERATURE_SPIKE_C, True))
    ).withColumn(
        "_wind",
        false_if_null(beyond_both("wind_kt", WIND_SPIKE_KT, False) & unsupported_by_gust_or_storm)
        | false_if_null(F.col("wind_kt") - F.col("gust_kt") > WIND_OVER_GUST_KT),
    )

    return (
        flagged.withColumn("temperature_c", F.when(~F.col("_temperature"), F.col("temperature_c")))
        .withColumn("wind_kt", F.when(~F.col("_wind"), F.col("wind_kt")))
        .withColumn(
            "removed_outliers", F.col("_temperature").cast("int") + F.col("_wind").cast("int")
        )
        .drop("_temperature", "_wind")
    )


def fill_single_gaps(hourly):
    def offered_to(hours, preference):
        return (
            hourly.withColumn(
                "weather_hour", F.col("weather_hour") + F.expr(f"INTERVAL {hours} HOURS")
            )
            .withColumn("hours_from_observation", F.lit(1))
            .withColumn("observations_in_hour", F.lit(0).cast("long"))
            .withColumn("removed_outliers", F.lit(0))
            .withColumn("_preference", F.lit(preference))
        )

    candidates = (
        hourly.withColumn("_preference", F.lit(0))
        .unionByName(offered_to(1, 1))
        .unionByName(offered_to(-1, 2))
    )
    values = [c for c in hourly.columns if c not in ("iata", "weather_hour")]

    return (
        candidates.groupBy("iata", "weather_hour")
        .agg(F.min_by(F.struct(*values), "_preference").alias("best"))
        .select("iata", "weather_hour", "best.*")
    )


def condition_code(condition):
    code = F.lit(None).cast("byte")
    for number, name in enumerate(CONDITIONS, start=1):
        code = F.when(condition == name, F.lit(number).cast("byte")).otherwise(code)
    return code


def condition_name(code):
    name = F.lit(None).cast("string")
    for number, text_value in enumerate(CONDITIONS, start=1):
        name = F.when(code == number, F.lit(text_value)).otherwise(name)
    return name


def flight_weather_columns(role):
    return {
        name: f"{role}_weather" if name == "weather_condition" else f"{role}_{name}"
        for name in FLIGHT_WEATHER
    }


def airport_hour_key(airport, timestamp):
    # Encode the UTC hour and airport code into one numeric broadcast join key.
    hours = F.floor(F.unix_timestamp(nearest_hour(timestamp)) / 3600)
    return hours * 65536 + F.conv(airport, 36, 10).cast("long")


def add_weather(flights, hourly):
    ends = (("origin", "scheduled_departure_utc"), ("destination", "scheduled_arrival_utc"))

    if hourly is not None:
        lookup = hourly.select(
            airport_hour_key(F.col("iata"), F.col("weather_hour")).alias("_weather_key"),
            F.struct(
                *[F.col(name).cast("float").alias(name) for name in FLIGHT_WEATHER[:-1]],
                condition_code(F.col("weather_condition")).alias("condition"),
            ).alias("_weather"),
        )

    # Enrich departure and arrival independently without dropping unmatched flights.
    for role, time_column in ends:
        names = flight_weather_columns(role)

        if hourly is None:
            for source, target in names.items():
                kind = "string" if source == "weather_condition" else "double"
                flights = flights.withColumn(target, F.lit(None).cast(kind))
            continue

        key = airport_hour_key(F.col(role), F.col(time_column))
        flights = flights.join(F.broadcast(lookup), key == F.col("_weather_key"), "left")
        for source, target in names.items():
            if source == "weather_condition":
                value = condition_name(F.col("_weather")["condition"])
            else:
                value = F.round(F.col("_weather")[source].cast("double"), 2)
            flights = flights.withColumn(target, value)
        flights = flights.drop("_weather_key", "_weather")

    return flights
