from pyspark.sql import functions as F

MIN_DELAY_MIN = -240  # Observed min: -128 min.
MAX_DELAY_MIN = 7200  # Observed max: 4413 min.
MAX_DISTANCE_MILES = 6000  # Observed max: 5095 miles.

LATE_MINUTES = 15  # BTS definition of a delayed flight.

FLIGHT_COLUMNS = [
    "FlightDate",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Origin",
    "Dest",
    "CRSDepTime",
    "DepDelay",
    "ArrDelay",
    "Cancelled",
    "Diverted",
    "Distance",
    "CRSArrTime",
    "CRSElapsedTime",
    "DepTime",
    "ArrTime",
    "CarrierDelay",
    "WeatherDelay",
    "NASDelay",
    "SecurityDelay",
    "LateAircraftDelay",
    "Tail_Number",
    "CancellationCode",
    "TaxiOut",
    "TaxiIn",
    "AirTime",
]

CANCELLATION_REASONS = {
    "A": "airline",
    "B": "weather",
    "C": "air traffic system",
    "D": "security",
}

DELAY_CAUSES = {
    "CarrierDelay": "carrier_delay",
    "WeatherDelay": "weather_delay",
    "NASDelay": "nas_delay",
    "SecurityDelay": "security_delay",
    "LateAircraftDelay": "late_aircraft_delay",
}

LINEAGE_COLUMNS = [
    "_source_file",
    "_ingestion_time",
    "_run_id",
]

FLIGHT_KEY = [
    "flight_date",
    "airline",
    "flight_number",
    "origin",
    "destination",
    "scheduled_departure",
]

FILE_PERIOD = r"_(\d{4})_(\d{1,2})\.csv$"

REJECT_REASONS = [
    "invalid_flight_date",
    "missing_airline",
    "invalid_flight_number",
    "missing_origin",
    "missing_destination",
    "invalid_scheduled_departure",
    "invalid_distance",
    "invalid_cancelled",
    "invalid_diverted",
    "conflicting_flight_status",
    "missing_departure_delay",
    "missing_arrival_delay",
    "same_origin_destination",
    "invalid_airport_code",
    "distance_out_of_range",
    "delay_out_of_range",
    "date_outside_source_period",
    "invalid_delay_cause",
]


def rules():
    return [
        (F.col("flight_date").isNull(), "invalid_flight_date"),
        (F.col("airline").isNull() | (F.length("airline") == 0), "missing_airline"),
        (F.col("flight_number").isNull(), "invalid_flight_number"),
        (F.col("origin").isNull() | (F.length("origin") == 0), "missing_origin"),
        (F.col("destination").isNull() | (F.length("destination") == 0), "missing_destination"),
        (
            F.col("scheduled_departure").isNull()
            | ~(
                F.col("scheduled_departure").between(0, 2400)
                & ((F.col("scheduled_departure") % 100) < 60)
            ),
            "invalid_scheduled_departure",
        ),
        (F.col("distance_miles").isNull() | (F.col("distance_miles") <= 0), "invalid_distance"),
        (F.col("cancelled").isNull() | ~F.col("cancelled").isin(0, 1), "invalid_cancelled"),
        (F.col("diverted").isNull() | ~F.col("diverted").isin(0, 1), "invalid_diverted"),
        ((F.col("cancelled") == 1) & (F.col("diverted") == 1), "conflicting_flight_status"),
        (
            (F.col("flight_status") == "completed") & F.col("departure_delay").isNull(),
            "missing_departure_delay",
        ),
        (
            (F.col("flight_status") == "completed") & F.col("arrival_delay").isNull(),
            "missing_arrival_delay",
        ),
        (F.col("origin") == F.col("destination"), "same_origin_destination"),
        (
            ~F.col("origin").rlike("^[A-Z0-9]{3}$") | ~F.col("destination").rlike("^[A-Z0-9]{3}$"),
            "invalid_airport_code",
        ),
        (F.col("distance_miles") > MAX_DISTANCE_MILES, "distance_out_of_range"),
        (
            ~F.col("departure_delay").between(MIN_DELAY_MIN, MAX_DELAY_MIN)
            | ~F.col("arrival_delay").between(MIN_DELAY_MIN, MAX_DELAY_MIN),
            "delay_out_of_range",
        ),
        (
            (F.year("flight_date") != F.regexp_extract("_source_file", FILE_PERIOD, 1).cast("int"))
            | (
                F.month("flight_date")
                != F.regexp_extract("_source_file", FILE_PERIOD, 2).cast("int")
            ),
            "date_outside_source_period",
        ),
        (F.least(*[F.col(name) for name in DELAY_CAUSES.values()]) < 0, "invalid_delay_cause"),
    ]


def positive_minutes(column):
    value = F.col(column).cast("double")
    return F.when(value >= 0, value)


def prepare_flights(df):
    required = FLIGHT_COLUMNS + LINEAGE_COLUMNS
    missing = set(required) - set(df.columns)
    if missing:
        raise ValueError(f"Missing source columns: {sorted(missing)}")

    df = df.select(*FLIGHT_COLUMNS, *LINEAGE_COLUMNS)

    code = F.upper(F.trim("CancellationCode"))
    cancellation_reason = F.when(
        F.col("Cancelled").cast("int") == 1,
        F.coalesce(
            *[F.when(code == c, F.lit(reason)) for c, reason in CANCELLATION_REASONS.items()]
        ),
    )

    df = df.select(
        F.to_date("FlightDate").alias("flight_date"),
        F.upper(F.trim("Reporting_Airline")).alias("airline"),
        F.col("Flight_Number_Reporting_Airline").cast("int").alias("flight_number"),
        F.upper(F.trim("Origin")).alias("origin"),
        F.upper(F.trim("Dest")).alias("destination"),
        F.col("CRSDepTime").cast("int").alias("scheduled_departure"),
        F.col("DepDelay").cast("double").alias("departure_delay"),
        F.col("ArrDelay").cast("double").alias("arrival_delay"),
        F.col("Cancelled").cast("int").alias("cancelled"),
        F.col("Diverted").cast("int").alias("diverted"),
        F.col("Distance").cast("double").alias("distance_miles"),
        F.col("CRSArrTime").cast("int").alias("scheduled_arrival"),
        F.col("CRSElapsedTime").cast("double").alias("scheduled_elapsed_min"),
        F.col("DepTime").cast("int").alias("actual_departure"),
        F.col("ArrTime").cast("int").alias("actual_arrival"),
        *[F.col(raw).cast("double").alias(name) for raw, name in DELAY_CAUSES.items()],
        F.when(F.trim("Tail_Number") != "", F.upper(F.trim("Tail_Number"))).alias("tail_number"),
        cancellation_reason.alias("cancellation_reason"),
        positive_minutes("TaxiOut").alias("taxi_out_min"),
        positive_minutes("TaxiIn").alias("taxi_in_min"),
        positive_minutes("AirTime").alias("air_time_min"),
        *LINEAGE_COLUMNS,
    )

    df = df.withColumn(
        "flight_status",
        F.when(F.col("cancelled") == 1, "cancelled")
        .when(F.col("diverted") == 1, "diverted")
        .otherwise("completed"),
    )

    # Reject structurally invalid flights, other inconsistencies are flagged during enrichment.
    rejection_rules = rules()

    failed = [
        (F.coalesce(condition, F.lit(False)), reason) for condition, reason in rejection_rules
    ]

    any_failed = failed[0][0]
    for condition, _ in failed[1:]:
        any_failed = any_failed | condition

    df = df.withColumn("is_valid", ~any_failed).withColumn(
        "reject_reason",
        F.when(
            any_failed,
            F.array_compact(
                F.array(*[F.when(condition, F.lit(reason)) for condition, reason in failed])
            ),
        ),
    )

    df = (
        df.withColumn("year", F.year("flight_date"))
        .withColumn("month", F.month("flight_date"))
        .withColumn("day_of_week", F.dayofweek("flight_date"))
        .withColumn("departure_hour", F.floor(F.col("scheduled_departure") / 100) % 24)
        .withColumn(
            "arrival_delayed_15",
            F.when(
                F.col("flight_status") == "completed",
                (F.col("arrival_delay") >= LATE_MINUTES).cast("int"),
            ),
        )
    )

    return df


def hhmm_to_minutes(column):
    c = F.col(column)
    return F.floor(c / 100) * 60 + (c % 100)


def add_minutes(timestamp, minutes):
    return F.timestamp_seconds(F.unix_timestamp(timestamp) + (minutes * 60).cast("long"))


def local_hhmm(timestamp, timezone_column):
    local = F.from_utc_timestamp(timestamp, F.col(timezone_column))
    return F.hour(local) * 100 + F.minute(local)


def add_utc_times(df):
    completed = F.col("flight_status") == "completed"
    departed = F.col("flight_status") != "cancelled"

    # Derive UTC departure from local airport time, then arrival from scheduled elapsed minutes.
    df = (
        df.withColumn(
            "scheduled_departure_local",
            add_minutes(
                F.col("flight_date").cast("timestamp"), hhmm_to_minutes("scheduled_departure")
            ),
        )
        .withColumn(
            "scheduled_departure_utc",
            F.to_utc_timestamp("scheduled_departure_local", F.col("origin_tz")),
        )
        .withColumn(
            "scheduled_arrival_utc",
            F.when(
                F.col("scheduled_elapsed_min") > 0,
                add_minutes(F.col("scheduled_departure_utc"), F.col("scheduled_elapsed_min")),
            ),
        )
        .withColumn(
            "actual_departure_utc",
            F.when(
                departed, add_minutes(F.col("scheduled_departure_utc"), F.col("departure_delay"))
            ),
        )
        .withColumn(
            "actual_arrival_utc",
            F.when(completed, add_minutes(F.col("scheduled_arrival_utc"), F.col("arrival_delay"))),
        )
        .withColumn(
            "scheduled_elapsed_valid", F.coalesce(F.col("scheduled_elapsed_min") > 0, F.lit(False))
        )
    )

    # Compare reconstructed local times with BTS values without changing the source times.
    return (
        df.withColumn(
            "scheduled_arrival_consistent",
            local_hhmm("scheduled_arrival_utc", "destination_tz")
            == (F.col("scheduled_arrival") % 2400),
        )
        .withColumn(
            "actual_departure_consistent",
            local_hhmm("actual_departure_utc", "origin_tz") == (F.col("actual_departure") % 2400),
        )
        .withColumn(
            "actual_arrival_consistent",
            local_hhmm("actual_arrival_utc", "destination_tz") == (F.col("actual_arrival") % 2400),
        )
    )


def drop_duplicates(flights):
    # Remove rows that are identical in the columns Silver reads, before the identity check.
    return flights.dropDuplicates([*FLIGHT_COLUMNS, "_source_file"])


def duplicate_keys(df, *group_by):
    return (
        df.groupBy(*group_by, *FLIGHT_KEY)
        .count()
        .filter(F.col("count") > 1)
        .groupBy(*group_by)
        .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("extra_rows"))
    )


def source_period():
    return F.concat_ws(
        "-",
        F.regexp_extract("_source_file", FILE_PERIOD, 1),
        F.lpad(F.regexp_extract("_source_file", FILE_PERIOD, 2), 2, "0"),
    )
