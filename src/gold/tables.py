from pyspark.sql import functions as F

from silver.flights import LATE_MINUTES

DELAY_CAUSES = ["carrier", "weather", "nas", "security", "late_aircraft"]
CANCELLATION_REASONS = ["airline", "weather", "air traffic system", "security"]


def performance_metrics(df, group_columns, causes=False):
    completed = F.col("flight_status") == "completed"
    cancelled = F.col("flight_status") == "cancelled"
    diverted = F.col("flight_status") == "diverted"
    late = completed & (F.col("arrival_delay") >= LATE_MINUTES)

    aggregates = [
        F.count("*").alias("total_flights"),
        F.sum(F.when(completed, 1).otherwise(0)).alias("completed_flights"),
        F.sum(F.when(cancelled, 1).otherwise(0)).alias("cancelled_flights"),
        F.sum(F.when(diverted, 1).otherwise(0)).alias("diverted_flights"),
        F.avg(F.when(completed, F.col("arrival_delay"))).alias("avg_arrival_delay_minutes"),
        F.avg(F.when(completed, F.col("departure_delay"))).alias("avg_departure_delay_minutes"),
        F.sum(F.when(late, 1).otherwise(0)).alias("arrival_delayed_15_flights"),
        F.round(F.avg(F.when(completed, F.col("taxi_out_min"))), 1).alias("avg_taxi_out_minutes"),
    ]

    if causes:
        aggregates += [
            F.coalesce(F.sum(F.when(completed, F.col(f"{cause}_delay"))), F.lit(0.0)).alias(
                f"{cause}_delay_minutes"
            )
            for cause in DELAY_CAUSES
        ]
        aggregates += [
            F.coalesce(F.sum((F.col("cancellation_reason") == reason).cast("int")), F.lit(0)).alias(
                "cancelled_" + reason.replace(" ", "_")
            )
            for reason in CANCELLATION_REASONS
        ]

    result = df.groupBy(*group_columns).agg(*aggregates)

    # Cancellation rate uses all flights, while arrival delay rate uses completed flights.
    return result.withColumn(
        "cancellation_rate_pct",
        F.round(F.col("cancelled_flights") / F.col("total_flights") * 100, 2),
    ).withColumn(
        "arrival_delay_rate_pct",
        F.when(
            F.col("completed_flights") > 0,
            F.round(F.col("arrival_delayed_15_flights") / F.col("completed_flights") * 100, 2),
        ),
    )


def airline_windows(metrics):
    metrics.createOrReplaceTempView("airline_month_metrics")

    result = metrics.sparkSession.sql("""
        SELECT
            *,
            RANK() OVER (
                PARTITION BY year, month
                ORDER BY arrival_delay_rate_pct ASC NULLS LAST
            ) AS punctuality_rank,
            COUNT(*) OVER (PARTITION BY year, month) AS airlines_in_month,
            LAG(year * 12 + month) OVER airline_months AS _previous_period,
            LAG(arrival_delay_rate_pct) OVER airline_months AS _previous_rate,
            SUM(cancelled_flights) OVER (
                PARTITION BY airline, year
                ORDER BY month
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ) AS cancellations_ytd
        FROM airline_month_metrics
        WINDOW airline_months AS (PARTITION BY airline ORDER BY year, month)
    """)

    consecutive = F.col("_previous_period") == F.col("year") * 12 + F.col("month") - 1
    previous_rate = F.when(consecutive, F.col("_previous_rate"))

    return (
        result.withColumn("previous_month_delay_rate_pct", previous_rate)
        .withColumn(
            "delay_rate_change_pts",
            F.round(F.col("arrival_delay_rate_pct") - previous_rate, 2),
        )
        .drop("_previous_period", "_previous_rate")
    )


def daily_windows(metrics):
    metrics.createOrReplaceTempView("daily_metrics")

    # RANGE covers seven calendar days rather than the previous seven rows.
    return metrics.sparkSession.sql("""
        SELECT
            *,
            ROUND(
                100 * SUM(arrival_delayed_15_flights) OVER last_7_days
                / SUM(completed_flights) OVER last_7_days, 2
            ) AS arrival_delay_rate_7d_pct,
            ROUND(
                100 * SUM(cancelled_flights) OVER last_7_days
                / SUM(total_flights) OVER last_7_days, 2
            ) AS cancellation_rate_7d_pct,
            COUNT(*) OVER last_7_days AS days_in_window
        FROM daily_metrics
        WINDOW last_7_days AS (
            ORDER BY datediff(flight_date, DATE'1970-01-01')
            RANGE BETWEEN 6 PRECEDING AND CURRENT ROW
        )
    """)


def cause_shares(metrics):
    minutes = [F.col(f"{cause}_delay_minutes") for cause in DELAY_CAUSES]
    result = metrics.withColumn("reported_delay_minutes", sum(minutes[1:], minutes[0]))

    for cause in DELAY_CAUSES:
        result = result.withColumn(
            f"{cause}_share_pct",
            F.when(
                F.col("reported_delay_minutes") > 0,
                F.round(F.col(f"{cause}_delay_minutes") / F.col("reported_delay_minutes") * 100, 2),
            ),
        )

    return result


def without_causes(metrics):
    return metrics.drop(
        *[f"{cause}_delay_minutes" for cause in DELAY_CAUSES],
        *["cancelled_" + reason.replace(" ", "_") for reason in CANCELLATION_REASONS],
    )


def weather_origin_destination(metrics):
    return metrics.select(
        "year",
        "month",
        "origin_weather",
        "destination_weather",
        "total_flights",
        "completed_flights",
        "cancelled_flights",
        "diverted_flights",
        "arrival_delayed_15_flights",
        F.col("cancelled_weather").alias("cancelled_reported_as_weather"),
        "arrival_delay_rate_pct",
        "cancellation_rate_pct",
    )


def add_airline_names(df, names):
    joined = df.join(F.broadcast(names), "airline", "left")
    return joined.withColumn("airline_name", F.coalesce(F.col("airline_name"), F.col("airline")))


def build_gold_tables(base, names):
    airline_month = base["airline_month"]

    return {
        "airline_performance": add_airline_names(
            airline_windows(without_causes(airline_month)), names
        ),
        "reported_reasons": add_airline_names(cause_shares(airline_month), names),
        "airport_performance": base["airport_month"],
        "weekday_hour_performance": base["weekday_hour_month"],
        "daily_trends": daily_windows(base["daily"].drop("year", "month")),
        "weather_at_origin": cause_shares(base["weather_month"]),
        "weather_origin_destination": weather_origin_destination(base["weather_ends_month"]),
    }
