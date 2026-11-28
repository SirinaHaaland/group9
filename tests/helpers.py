from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from silver.airports import prepare_airports
from silver.flights import add_utc_times, prepare_flights


def flight_row(**overrides):
    row = {
        "FlightDate": "2025-01-01",
        "Reporting_Airline": "AA",
        "Flight_Number_Reporting_Airline": "100",
        "Origin": "JFK",
        "Dest": "LAX",
        "CRSDepTime": "0930",
        "DepDelay": "5",
        "ArrDelay": "10",
        "Cancelled": "0",
        "Diverted": "0",
        "Distance": "2475",
        "CRSArrTime": "1245",
        "CRSElapsedTime": "375",
        "DepTime": "0935",
        "ArrTime": "1255",
        "CarrierDelay": None,
        "WeatherDelay": None,
        "NASDelay": None,
        "SecurityDelay": None,
        "LateAircraftDelay": None,
        "Tail_Number": "N100AA",
        "CancellationCode": None,
        "TaxiOut": "15",
        "TaxiIn": "6",
        "AirTime": "340",
        "_source_file": "flights_2025_1.csv",
        "_ingestion_time": "2025-01-02T00:00:00+00:00",
        "_run_id": "test-bronze-run",
    }
    row.update(overrides)
    return row


def bronze_frame(spark, rows):
    columns = list(flight_row().keys())

    schema = StructType([StructField(c, StringType(), True) for c in columns])

    data = [tuple(row.get(c) for c in columns) for row in rows]

    return spark.createDataFrame(data, schema=schema)


def process_flights(spark, rows):
    return prepare_flights(bronze_frame(spark, rows))


def first_with_text_timestamps(df):
    columns = [
        F.date_format(field.name, "yyyy-MM-dd HH:mm:ss").alias(field.name)
        if isinstance(field.dataType, TimestampType)
        else F.col(field.name)
        for field in df.schema.fields
    ]
    return df.select(*columns).first()


def utc_row(spark, origin_tz="America/New_York", destination_tz="America/Los_Angeles", **changes):
    flights = (
        process_flights(spark, [flight_row(**changes)])
        .withColumn("origin_tz", F.lit(origin_tz))
        .withColumn("destination_tz", F.lit(destination_tz))
    )
    return first_with_text_timestamps(add_utc_times(flights))


def airport_row(iata, name, latitude="40", longitude="-73", timezone="America/New_York"):
    return (iata, name, "United States", latitude, longitude, timezone)


def airport_lookup(spark, rows):
    columns = ["IATA", "Name", "Country", "Latitude", "Longitude", "TzDatabaseTimezone"]
    df = spark.createDataFrame(rows, columns)
    return prepare_airports(df)


GATE_LIMITS = {
    "max_rejected_pct": 1.0,
    "max_unmatched_airport_pct": 0.0,
    "max_time_mismatch_pct": 0.1,
    "max_identity_conflicts": 0,
    "max_missing_utc": 0,
    "min_time_check_coverage_pct": 99.0,
    "max_missing_weather_pct": 1.0,
}


def gate_report(**overrides):
    report = {
        "source_records": 1000,
        "accepted_records": 990,
        "rejected_records": 10,
        "identity_conflicts": 0,
        "unmatched_origin_records": 0,
        "unmatched_destination_records": 0,
        "scheduled_arrival_mismatches": 0,
        "actual_departure_mismatches": 0,
        "actual_arrival_mismatches": 0,
        "scheduled_arrival_checked": 990,
        "actual_departure_checked": 990,
        "actual_arrival_checked": 990,
        "missing_utc": 0,
        "missing_origin_weather": 0,
        "missing_destination_weather": 0,
    }
    report.update(overrides)
    return report
