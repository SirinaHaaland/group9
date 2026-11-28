import csv
import logging
import re
from collections import Counter
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pyspark.sql import functions as F

from common.config import AIRPORT_OVERRIDES, WEATHER_STATIONS

logger = logging.getLogger(__name__)

US_TERRITORIES = [
    "Puerto Rico",
    "Virgin Islands",
    "Guam",
    "Northern Mariana Islands",
    "American Samoa",
]
EARTH_RADIUS_MILES = 3958.8
DISTANCE_TOLERANCE_MILES = 15  # Observed maximum difference: 12 miles.


def add_distance_check(flights):
    lat1, lat2 = F.radians("origin_latitude"), F.radians("destination_latitude")
    longitude_difference = F.radians(F.col("destination_longitude") - F.col("origin_longitude"))
    latitude_term = F.pow(F.sin((lat2 - lat1) / 2), 2)
    longitude_term = F.cos(lat1) * F.cos(lat2) * F.pow(F.sin(longitude_difference / 2), 2)
    haversine = latitude_term + longitude_term
    great_circle = F.round(2 * EARTH_RADIUS_MILES * F.asin(F.sqrt(haversine)), 0)

    # Flag distance disagreements without replacing the distance reported by BTS.
    return flights.withColumn("great_circle_miles", great_circle).withColumn(
        "distance_consistent",
        F.abs(F.col("distance_miles") - F.col("great_circle_miles")) <= DISTANCE_TOLERANCE_MILES,
    )


def prepare_airports(df):
    required = ["IATA", "Name", "Country", "Latitude", "Longitude", "TzDatabaseTimezone"]
    missing = set(required) - set(df.columns)
    if missing:
        raise ValueError(f"Missing airport columns: {sorted(missing)}")

    if "ICAO" in df.columns:
        icao = F.when(F.trim("ICAO").rlike("^[A-Z0-9]{4}$"), F.upper(F.trim("ICAO")))
    else:
        icao = F.lit(None).cast("string")

    country = F.trim("Country")
    is_territory = country.isin(*US_TERRITORIES)

    airports = df.select(
        F.upper(F.trim("IATA")).alias("iata"),
        F.trim("Name").alias("airport_name"),
        F.when(is_territory, F.lit("United States")).otherwise(country).alias("country"),
        F.when(is_territory, country).alias("territory"),
        F.col("Latitude").cast("double").alias("latitude"),
        F.col("Longitude").cast("double").alias("longitude"),
        F.when(F.col("TzDatabaseTimezone").isin("\\N", ""), F.lit(None))
        .otherwise(F.trim("TzDatabaseTimezone"))
        .alias("timezone"),
        icao.alias("icao"),
    )

    airports = airports.filter(
        F.col("iata").rlike("^[A-Z0-9]{3}$")
        & F.col("airport_name").isNotNull()
        & F.col("latitude").between(-90, 90)
        & F.col("longitude").between(-180, 180)
    ).dropDuplicates()

    # Exclude ambiguous IATA codes to prevent one flight from matching multiple airports.
    unique_codes = airports.groupBy("iata").count().filter(F.col("count") == 1).select("iata")

    return airports.join(unique_codes, "iata", "inner")


AIRPORT_FIELDS = [
    "iata",
    "airport_name",
    "country",
    "territory",
    "latitude",
    "longitude",
    "timezone",
    "icao",
    "weather_station",
]
AIRPORT_SCHEMA = (
    "iata string, airport_name string, country string, territory string, latitude double, "
    "longitude double, timezone string, icao string, weather_station string"
)
ALLOWED_REPLACEMENTS = {"BIH"}


def read_airport_overrides(path):
    rows = []
    with Path(path).open(newline="") as f:
        for line in csv.DictReader(f):
            values = {
                name: (value or "").strip() for name, value in line.items() if name is not None
            }
            try:
                row = {
                    "iata": values.get("iata", "").upper(),
                    "airport_name": values.get("airport_name", ""),
                    "country": values.get("country", ""),
                    "territory": values.get("territory") or None,
                    "latitude": float(values["latitude"]),
                    "longitude": float(values["longitude"]),
                    "timezone": values.get("timezone", ""),
                    "icao": values.get("icao", "").upper() or None,
                }
                ZoneInfo(row["timezone"])
            except (KeyError, TypeError, ValueError, ZoneInfoNotFoundError) as error:
                raise ValueError(f"Invalid airport override record: {line} ({error})") from error

            if (
                not re.fullmatch(r"[A-Z0-9]{3}", row["iata"])
                or not row["airport_name"]
                or not -90 <= row["latitude"] <= 90
                or not -180 <= row["longitude"] <= 180
            ):
                raise ValueError(f"Invalid airport override record: {line}")

            rows.append(row)

    return rows


def weather_station(icao, iata=None, exceptions=None):
    if exceptions and iata in exceptions:
        return exceptions[iata]
    if not icao:
        return None
    return icao.removeprefix("K")


def read_station_exceptions(path=WEATHER_STATIONS):
    if not Path(path).is_file():
        raise FileNotFoundError(f"Missing weather station exceptions: {path}")
    with Path(path).open(newline="") as f:
        return {
            line["iata"].strip().upper(): line["station"].strip().upper()
            for line in csv.DictReader(f)
        }


def check_unique_airports(rows):
    rows_per_code = Counter(row["iata"] for row in rows)
    repeated = sorted(code for code, count in rows_per_code.items() if count > 1)
    if repeated:
        raise ValueError(f"Duplicate airport codes: {repeated}")


def add_airport_overrides(spark, airport_lookup):
    if not AIRPORT_OVERRIDES.is_file():
        raise FileNotFoundError(f"Missing airport overrides: {AIRPORT_OVERRIDES}")

    overrides = read_airport_overrides(AIRPORT_OVERRIDES)
    replaced_codes = {row["iata"] for row in overrides}

    source_fields = [f for f in AIRPORT_FIELDS if f != "weather_station"]
    original = [row.asDict() for row in airport_lookup.select(*source_fields).collect()]

    replaced = replaced_codes & {row["iata"] for row in original}
    # Only explicitly approved overrides may replace existing airport records.
    unexpected = replaced - ALLOWED_REPLACEMENTS

    if unexpected:
        raise ValueError(f"Unexpected airport override conflicts: {sorted(unexpected)}")

    if replaced:
        logger.info(f"Airport overrides applied: {sorted(replaced)}")

    merged = [row for row in original if row["iata"] not in replaced_codes] + overrides
    check_unique_airports(merged)

    exceptions = read_station_exceptions()
    for row in merged:
        row["weather_station"] = weather_station(row["icao"], row["iata"], exceptions)

    return spark.createDataFrame(
        [tuple(row[field] for field in AIRPORT_FIELDS) for row in merged],
        schema=AIRPORT_SCHEMA,
    )


def add_airports(flights, airports):
    def airport_as(role):
        return airports.select(
            F.col("iata").alias(role),
            F.col("airport_name").alias(f"{role}_airport_name"),
            F.col("country").alias(f"{role}_country"),
            F.col("territory").alias(f"{role}_territory"),
            F.col("latitude").alias(f"{role}_latitude"),
            F.col("longitude").alias(f"{role}_longitude"),
            F.col("timezone").alias(f"{role}_tz"),
        )

    # Broadcast the small lookup and keep flights even when airport metadata is missing.
    with_origin = flights.join(F.broadcast(airport_as("origin")), "origin", "left")
    return with_origin.join(F.broadcast(airport_as("destination")), "destination", "left")
