import io
import json
from datetime import date

import pytest
from pyspark.sql import functions as F

from bronze import download, ingest
from silver.airports import AIRPORT_SCHEMA, weather_station
from silver.weather import (
    add_weather,
    hourly_weather,
    observation_quality,
    parse_observations,
)

COLUMNS = ["station", "valid", *ingest.WEATHER_FIELDS, "_source_file"]


def observation(station="ATL", valid="2025-07-01 10:52", **values):
    row = {
        "station": station,
        "valid": valid,
        "tmpf": "68.00",
        "dwpf": "50.00",
        "sknt": "5.00",
        "gust": None,
        "vsby": "10.00",
        "p01i": "0.00",
        "wxcodes": None,
        "skyc1": "CLR",
        "skyl1": None,
        "_source_file": "weather_2025_7.csv",
    }
    row.update(values)
    return tuple(row[c] for c in COLUMNS)


def bronze_weather(spark, rows):
    return spark.createDataFrame(rows, ", ".join(f"{c} string" for c in COLUMNS))


def airport_table(spark):
    rows = [
        ("ATL", "Atlanta", "United States", None, 33.6, -84.4, "America/New_York", "KATL", "ATL"),
        (
            "HHH",
            "Hilton Head",
            "United States",
            None,
            32.2,
            -80.7,
            "America/New_York",
            "KHXD",
            "HXD",
        ),
    ]
    return spark.createDataFrame(rows, schema=AIRPORT_SCHEMA)


def hourly(spark, rows):
    return hourly_weather(parse_observations(bronze_weather(spark, rows)), airport_table(spark))


def with_hours(df):
    return df.withColumn("hour_text", F.date_format("weather_hour", "yyyy-MM-dd HH:mm"))


def test_station_codes():
    assert weather_station("KATL") == "ATL"
    assert weather_station("PHNL") == "PHNL"
    assert weather_station("KHXD", "HHH") == "HXD"
    assert weather_station("KPBI", "PBI", {"PBI": "DJT"}) == "DJT"
    assert weather_station(None) is None


def test_one_row_per_airport_and_hour(spark):
    rows = [
        observation(valid="2025-07-01 10:52", tmpf="68.00"),
        observation(valid="2025-07-01 10:35", tmpf="50.00"),
        observation(valid="2025-07-01 11:52", tmpf="86.00"),
        observation(station="HXD", valid="2025-07-01 10:50"),
    ]
    observed = hourly(spark, rows).filter("hours_from_observation = 0")
    result = {(r.iata, r.hour_text): r for r in with_hours(observed).collect()}

    assert set(result) == {
        ("ATL", "2025-07-01 11:00"),
        ("ATL", "2025-07-01 12:00"),
        ("HHH", "2025-07-01 11:00"),
    }
    eleven = result[("ATL", "2025-07-01 11:00")]
    assert eleven.temperature_c == 20.0
    assert eleven.observations_in_hour == 2
    assert result[("ATL", "2025-07-01 12:00")].temperature_c == 30.0


def test_overlapping_weather_observations(spark):
    rows = [
        observation(valid="2025-07-31 23:52", _source_file="weather_2025_7.csv"),
        observation(valid="2025-07-31 23:52", _source_file="weather_2025_8.csv"),
        observation(valid="2025-07-31 23:40", _source_file="weather_2025_8.csv"),
    ]
    row = hourly(spark, rows).filter("hours_from_observation = 0").first()

    assert row.observations_in_hour == 2


def test_weather_batch_consistency(spark):
    july_file = [
        observation(valid="2025-07-31 20:52", tmpf="68.00"),
        observation(valid="2025-07-31 22:52", tmpf="70.00"),
        observation(valid="2025-07-31 23:52", tmpf="71.00"),
    ]
    august_file = [
        observation(valid="2025-07-31 22:52", tmpf="70.00", _source_file="weather_2025_8.csv"),
        observation(valid="2025-07-31 23:52", tmpf="71.00", _source_file="weather_2025_8.csv"),
        observation(valid="2025-08-01 00:52", tmpf="72.00", _source_file="weather_2025_8.csv"),
    ]

    def july_hours(rows):
        table = hourly(spark, rows).filter(F.month("weather_hour") == 7)
        return [row.asDict() for row in table.orderBy("iata", "weather_hour").collect()]

    alone = july_hours(july_file)
    borrowed = [row["weather_hour"].hour for row in alone if row["hours_from_observation"] != 0]
    assert 22 in borrowed
    assert july_hours(july_file + august_file) == alone


def test_deterministic_weather_selection(spark):
    def kept(rows):
        row = hourly(spark, rows).filter("hours_from_observation = 0").first()
        return row.temperature_c, row.wind_kt, row.observations_in_hour

    versions = [
        observation(valid="2025-07-01 10:52", tmpf="68.00", sknt="5.00"),
        observation(valid="2025-07-01 10:52", tmpf="50.00", sknt="9.00"),
    ]
    assert kept(versions) == kept(versions[::-1])
    assert kept(versions)[2] == 1
    assert kept(versions)[:2] in [(20.0, 5.0), (10.0, 9.0)]

    equally_close = [
        observation(valid="2025-07-01 10:45", tmpf="50.00"),
        observation(valid="2025-07-01 11:15", tmpf="86.00"),
    ]
    assert kept(equally_close) == kept(equally_close[::-1]) == (30.0, 5.0, 2)

    across_files = [
        observation(valid="2025-07-31 22:52", tmpf="68.00", _source_file="weather_2025_7.csv"),
        observation(valid="2025-07-31 22:52", tmpf="50.00", _source_file="weather_2025_8.csv"),
    ]
    assert kept(across_files) == kept(across_files[::-1]) == (20.0, 5.0, 1)

    with_null = [
        observation(valid="2025-07-01 10:52", tmpf="68.00", gust=None),
        observation(valid="2025-07-01 10:52", tmpf="68.00", gust="20.00"),
    ]
    assert kept(with_null) == kept(with_null[::-1])


def test_airport_hour_key(spark):
    from silver.weather import airport_hour_key

    rows = [
        ("ATL", "2025-07-01 11:20:00"),
        ("ATL", "2025-07-01 10:40:00"),
        ("LAX", "2025-07-01 11:20:00"),
        ("ATL", "2025-07-01 12:20:00"),
        ("9A1", "2025-07-01 11:20:00"),
    ]
    frame = spark.createDataFrame(rows, "airport string, time string")
    key = airport_hour_key(F.col("airport"), F.to_timestamp("time"))
    keys = [r.key for r in frame.select(key.alias("key")).collect()]

    assert keys[0] == keys[1]
    assert len(set(keys)) == 4
    assert all(isinstance(k, int) for k in keys)


def test_implausible_weather_values(spark):
    row = hourly(spark, [observation(tmpf="900.00", sknt="12.00")]).first()

    assert row.temperature_c is None
    assert row.wind_kt == 12.0

    row = (
        hourly(spark, [observation(tmpf="136.40", sknt="150.00")])
        .filter("hours_from_observation = 0")
        .first()
    )

    assert row.temperature_c is None
    assert row.wind_kt is None


def test_wind_boundary(spark):
    from silver.weather import WEATHER_PLAUSIBLE

    limit = WEATHER_PLAUSIBLE["wind_kt"][1]

    def wind(knots):
        rows = hourly(spark, [observation(sknt=f"{knots:.2f}")])
        return rows.filter("hours_from_observation = 0").first().wind_kt

    assert wind(limit) == limit
    assert wind(limit + 0.1) is None


def test_unknown_station_and_bad_time_are_dropped_and_counted(spark):
    rows = [
        observation(),
        observation(station="ZZZ"),
        observation(valid="not a time"),
        observation(tmpf="900.00"),
    ]
    observations = parse_observations(bronze_weather(spark, rows))

    real = hourly_weather(observations, airport_table(spark)).filter("hours_from_observation = 0")
    assert real.count() == 1

    counts = observation_quality(observations, airport_table(spark))["2025-07"]
    assert counts["observations"] == 4
    assert counts["unknown_station"] == 1
    assert counts["unreadable_time"] == 1
    assert counts["implausible_values"] == 1


@pytest.mark.parametrize(
    "values,expected",
    [
        ({}, "fair"),
        ({"wxcodes": "-RA BR"}, "rain"),
        ({"p01i": "0.05"}, "rain"),
        ({"wxcodes": "+TSRA"}, "thunderstorm"),
        ({"wxcodes": "-SN"}, "snow or ice"),
        ({"wxcodes": "FZRA"}, "snow or ice"),
        ({"vsby": "0.25"}, "fog or low visibility"),
        ({"wxcodes": "BR"}, "fair"),
        ({"sknt": "30.00"}, "strong wind"),
        ({"gust": "40.00"}, "strong wind"),
        ({"vsby": None, "sknt": None}, None),
        ({"vsby": None, "sknt": None, "wxcodes": "TS"}, "thunderstorm"),
        ({"vsby": None, "sknt": None, "p01i": "0.10"}, "rain"),
    ],
)
def test_weather_condition(spark, values, expected):
    assert hourly(spark, [observation(**values)]).first().weather_condition == expected


def test_a_missing_hour_borrows_from_its_neighbour(spark):
    rows = [
        observation(valid="2025-07-01 09:52", tmpf="50.00"),
        # 11:00 is missing.
        observation(valid="2025-07-01 11:52", tmpf="86.00"),
    ]
    result = {r.hour_text: r for r in with_hours(hourly(spark, rows)).collect()}

    assert result["2025-07-01 10:00"].hours_from_observation == 0
    assert result["2025-07-01 11:00"].hours_from_observation == 1
    assert result["2025-07-01 11:00"].temperature_c == 10.0
    assert result["2025-07-01 12:00"].temperature_c == 30.0
    assert result["2025-07-01 13:00"].temperature_c == 30.0
    assert "2025-07-01 14:00" not in result


def flights_frame(spark, rows):
    return (
        spark.createDataFrame(rows, "origin string, destination string, dep string, arr string")
        .withColumn("scheduled_departure_utc", F.to_timestamp("dep"))
        .withColumn("scheduled_arrival_utc", F.to_timestamp("arr"))
    )


def test_flights_get_weather_of_the_nearest_hour(spark):
    weather = hourly(
        spark,
        [
            observation(valid="2025-07-01 10:52", wxcodes="TS"),
            observation(station="HXD", valid="2025-07-01 12:50", tmpf="50.00"),
        ],
    )
    flights = flights_frame(
        spark,
        [
            ("ATL", "HHH", "2025-07-01 11:20:00", "2025-07-01 12:40:00"),
            (
                "ATL",
                "HHH",
                "2025-07-01 14:00:00",
                "2025-07-01 15:00:00",
            ),  # No weather at those hours.
            ("ATL", "HHH", "2025-07-01 11:10:00", None),
        ],
    )

    rows = add_weather(flights, weather).orderBy("dep").collect()

    assert len(rows) == 3
    assert rows[1].origin_weather == "thunderstorm"
    assert rows[1].destination_temperature_c == 10.0
    assert rows[1].destination_weather == "fair"
    assert rows[2].origin_weather is None and rows[2].destination_weather is None
    assert rows[0].origin_weather == "thunderstorm" and rows[0].destination_weather is None


def test_no_weather_ingested_gives_empty_columns(spark):
    flights = flights_frame(spark, [("ATL", "HHH", "2025-07-01 11:20:00", "2025-07-01 12:40:00")])

    row = add_weather(flights, None).first()

    assert row.origin_weather is None
    assert row.destination_visibility_miles is None


def test_weather_request_is_padded_around_the_month():
    url = download.weather_url(2025, 12, ["ATL", "PHNL"])

    assert "station=ATL&station=PHNL" in url
    assert "year1=2025&month1=11&day1=30" in url
    assert "year2=2026&month2=1&day2=4" in url
    assert "tz=Etc%2FUTC" in url
    assert "data=all" in url
    assert download.weather_url(2025, 3, ["ATL"]).count("year1=2025&month1=2&day1=28") == 1


def test_invalid_weather_response(tmp_path, monkeypatch):
    answers = [
        b"Too many requests from your IP address",
        b"station,valid,tmpf\nATL,2025-07-01 00:52,80\n",
    ]

    monkeypatch.setattr(
        download.urllib.request, "urlopen", lambda url, timeout: io.BytesIO(answers.pop(0))
    )
    monkeypatch.setattr(download.time, "sleep", lambda seconds: None)

    target = tmp_path / "weather_2025_7.csv"
    assert download.download("http://example/weather", target, looks_right=download.is_weather_csv)
    assert target.read_bytes().startswith(b"station,valid")

    monkeypatch.setattr(
        download.urllib.request, "urlopen", lambda url, timeout: io.BytesIO(b"Too many requests")
    )
    with pytest.raises(RuntimeError, match="Invalid download"):
        download.download(
            "http://example/weather", tmp_path / "other.csv", looks_right=download.is_weather_csv
        )
    assert not (tmp_path / "other.csv").exists()


def test_weather_goes_through_the_same_bronze_steps(spark, tmp_path):
    source = tmp_path / "weather_2025_7.csv"
    source.write_text(
        "station,valid," + ",".join(ingest.WEATHER_FIELDS) + "\n"
        "ATL,2025-07-01 00:52,82.00,71.00,6.00,18.00,10.00,0.00,TS,SCT,3800.00\n"
        "ATL,2025-07-01 01:52,80.00,70.00,4.00,,10.00,0.00,,CLR,\n"
    )
    bronze = tmp_path / "bronze"

    assert (
        ingest.ingest_file(spark, source, bronze, bronze / "manifests", dataset="weather")
        == "ingested"
    )

    manifest = json.loads((bronze / "manifests" / "weather_2025_07.json").read_text())
    assert manifest["dataset"] == "iem_asos_weather"
    assert manifest["row_count"] == 2 and manifest["corrupt_records"] == 0
    assert spark.read.parquet(str(bronze / "weather" / "period=2025-07")).count() == 2
    assert date.fromisoformat(manifest["ingestion_time_utc"][:10])

    assert (
        ingest.ingest_file(spark, source, bronze, bronze / "manifests", dataset="weather")
        == "skipped"
    )


def hours_of(spark, values, **fixed):
    rows = [
        observation(valid=f"2025-07-01 {9 + i:02d}:52", **{**fixed, **value})
        for i, value in enumerate(values)
    ]
    result = (
        hourly(spark, rows).filter("hours_from_observation = 0").orderBy("weather_hour").collect()
    )
    return result


def test_temperature_spike(spark):
    spike = hours_of(spark, [{"tmpf": "68.00"}, {"tmpf": "113.00"}, {"tmpf": "69.80"}])
    assert [r.temperature_c for r in spike] == [20.0, None, 21.0]
    assert [r.removed_outliers for r in spike] == [0, 1, 0]
    assert spike[1].wind_kt == 5.0

    front = hours_of(spark, [{"tmpf": "68.00"}, {"tmpf": "95.00"}, {"tmpf": "96.80"}])
    assert [r.temperature_c for r in front] == [20.0, 35.0, 36.0]


def test_unsupported_wind_spike(spark):
    calm = {"sknt": "5.00"}

    error = hours_of(spark, [calm, {"sknt": "60.00"}, calm])
    assert [r.wind_kt for r in error] == [5.0, None, 5.0]
    assert error[1].weather_condition == "fair"

    squall = hours_of(spark, [calm, {"sknt": "60.00", "gust": "75.00"}, calm])
    assert squall[1].wind_kt == 60.0 and squall[1].weather_condition == "strong wind"

    storm = hours_of(spark, [calm, {"sknt": "60.00", "wxcodes": "+TSRA"}, calm])
    assert storm[1].wind_kt == 60.0 and storm[1].weather_condition == "thunderstorm"


def test_wind_exceeds_gust(spark):
    row = (
        hourly(spark, [observation(sknt="80.00", gust="23.00")])
        .filter("hours_from_observation = 0")
        .first()
    )

    assert row.wind_kt is None and row.gust_kt == 23.0
    assert row.removed_outliers == 1
