import logging
import re
import shutil
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import date, timedelta
from pathlib import Path

logger = logging.getLogger(__name__)

EXPECTED_MONTHS = set(range(1, 13))


BTS_ZIP = "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
BTS_URL = "https://transtats.bts.gov/PREZIP/" + BTS_ZIP
OPENFLIGHTS_COMMIT = "cd163fa17710f3135540651626ad719dd5322a05"
AIRPORTS_URL = (
    f"https://raw.githubusercontent.com/jpatokal/openflights/{OPENFLIGHTS_COMMIT}/data/airports.dat"
)
WEATHER_URL = "https://mesonet.agron.iastate.edu/cgi-bin/request/asos.py"
WEATHER_FILE = "weather_{year}_{month}.csv"
WEATHER_PAUSE_SECONDS = 15
DOWNLOAD_ATTEMPTS = 3


def get_period(filename):
    match = re.search(r"_(\d{4})_(\d{1,2})\.csv$", filename)

    if not match:
        raise ValueError(f"Cannot identify reporting period: {filename}")

    year, month = int(match.group(1)), int(match.group(2))

    if not 1 <= month <= 12:
        raise ValueError(f"Invalid month: {month}")

    return year, month


def download(url, target, looks_right=None):
    if target.exists():
        return True

    target.parent.mkdir(parents=True, exist_ok=True)
    # Download to .part before renaming
    partial = target.with_name(target.name + ".part")

    for attempt in range(1, DOWNLOAD_ATTEMPTS + 1):
        try:
            with urllib.request.urlopen(url, timeout=300) as response, partial.open("wb") as f:
                shutil.copyfileobj(response, f)
            if looks_right is None or looks_right(partial):
                break
            if attempt == DOWNLOAD_ATTEMPTS:
                partial.unlink()
                raise RuntimeError(f"Invalid download: {target.name}")
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return False
            if error.code < 500 or attempt == DOWNLOAD_ATTEMPTS:
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if attempt == DOWNLOAD_ATTEMPTS:
                raise

        logger.warning(f"Retrying download: {target.name} (attempt {attempt})")
        time.sleep(30 * attempt)

    partial.replace(target)
    logger.info(f"Downloaded: {target.name}")
    return True


def extract_csv(zip_path, folder):
    try:
        with zipfile.ZipFile(zip_path) as archive:
            for member in archive.namelist():
                name = Path(member).name
                if not name.endswith(".csv"):
                    continue
                partial = folder / (name + ".part")
                with archive.open(member) as src, partial.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                partial.replace(folder / name)
    except zipfile.BadZipFile as error:
        zip_path.unlink()
        raise RuntimeError(f"Invalid ZIP removed: {zip_path.name}") from error


def download_missing(source_dir, years):
    for year in years:
        year_dir = source_dir / str(year)
        year_dir.mkdir(parents=True, exist_ok=True)

        present = {get_period(p.name)[1] for p in year_dir.glob("On_Time_Reporting_Carrier_*.csv")}

        for month in sorted(EXPECTED_MONTHS - present):
            zip_path = year_dir / BTS_ZIP.format(year=year, month=month)
            # Stop at the first unpublished month
            if not download(BTS_URL.format(year=year, month=month), zip_path):
                logger.info(f"{year}-{month:02d} not published yet")
                break

            extract_csv(zip_path, year_dir)

    download(AIRPORTS_URL, source_dir / "openflights_airports.dat")


def weather_url(year, month, stations):
    first = date(year, month, 1)
    # Include surrounding days to cover flights near month boundaries.
    start = first - timedelta(days=1)
    end = (first + timedelta(days=32)).replace(day=1) + timedelta(days=3)

    query = [
        *[("station", station) for station in stations],
        ("data", "all"),
        ("year1", start.year),
        ("month1", start.month),
        ("day1", start.day),
        ("year2", end.year),
        ("month2", end.month),
        ("day2", end.day),
        ("tz", "Etc/UTC"),
        ("format", "onlycomma"),
        ("latlon", "no"),
        ("elev", "no"),
        ("missing", "empty"),
        ("trace", "0.0001"),
        ("direct", "no"),
        ("report_type", "3"),
    ]
    return WEATHER_URL + "?" + urllib.parse.urlencode(query)


def is_weather_csv(path):
    with path.open("rb") as f:
        return f.readline().startswith(b"station,valid")


def airports_in_flights(spark, bronze_dir, year, month):
    flights = spark.read.parquet(str(bronze_dir / "flights" / f"period={year}-{month:02d}"))
    codes = flights.select("Origin").union(flights.select("Dest")).distinct().collect()
    return {row[0] for row in codes if row[0]}


def download_weather(spark, source_dir, bronze_dir, periods, airport_lookup):
    missing = [
        (year, month)
        for year, month in periods
        if not (
            source_dir / "weather" / str(year) / WEATHER_FILE.format(year=year, month=month)
        ).exists()
    ]
    if not missing:
        return

    lookup = airport_lookup(spark, spark.read.parquet(str(bronze_dir / "airports")))
    station_of = {
        row["iata"]: row["weather_station"]
        for row in lookup.select("iata", "weather_station").collect()
    }

    for year, month in missing:
        target = source_dir / "weather" / str(year) / WEATHER_FILE.format(year=year, month=month)
        airports = airports_in_flights(spark, bronze_dir, year, month)
        stations = sorted({station_of[a] for a in airports if station_of.get(a)})

        logger.info(
            f"Weather {year}-{month:02d}: {len(stations)} stations for {len(airports)} airports"
        )
        if not download(weather_url(year, month, stations), target, looks_right=is_weather_csv):
            raise RuntimeError(f"Weather download failed for {year}-{month:02d}: HTTP 404")
        time.sleep(WEATHER_PAUSE_SECONDS)
