import pytest
from helpers import (
    airport_lookup,
    airport_row,
    bronze_frame,
    flight_row,
    process_flights,
    utc_row,
)
from pyspark.sql import functions as F

from silver.airports import add_airports
from silver.clean import plan_partitions
from silver.flights import (
    drop_duplicates,
    duplicate_keys,
)


@pytest.mark.parametrize(
    "changes,status",
    [
        ({}, "completed"),
        (
            {"Cancelled": "1", "DepDelay": None, "ArrDelay": None},
            "cancelled",
        ),
        (
            {"Diverted": "1", "ArrDelay": None},
            "diverted",
        ),
    ],
)
def test_valid_flights(spark, changes, status):
    df = process_flights(spark, [flight_row(**changes)])
    result = df.first()

    assert result.is_valid is True
    assert result.flight_status == status


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"FlightDate": None}, "invalid_flight_date"),
        ({"Origin": None}, "missing_origin"),
        ({"Distance": "-10"}, "invalid_distance"),
        ({"Distance": "0"}, "invalid_distance"),
        ({"Cancelled": "2"}, "invalid_cancelled"),
        ({"CRSDepTime": "2460"}, "invalid_scheduled_departure"),
        ({"CRSDepTime": None}, "invalid_scheduled_departure"),
        ({"Cancelled": "1", "Diverted": "1"}, "conflicting_flight_status"),
        ({"ArrDelay": None}, "missing_arrival_delay"),
        ({"Dest": "JFK"}, "same_origin_destination"),
        ({"Origin": "J1"}, "invalid_airport_code"),
        ({"Distance": "99999"}, "distance_out_of_range"),
        ({"ArrDelay": "99999"}, "delay_out_of_range"),
        ({"FlightDate": "2025-02-01"}, "date_outside_source_period"),
        ({"ArrDelay": "30", "WeatherDelay": "-5"}, "invalid_delay_cause"),
    ],
)
def test_invalid_flights(spark, changes, reason):
    df = process_flights(spark, [flight_row(**changes)])
    result = df.first()

    assert result.is_valid is False
    assert reason in result.reject_reason


def test_delay_boundary(spark):
    from silver.flights import MAX_DELAY_MIN, MIN_DELAY_MIN

    for delay in (MIN_DELAY_MIN, MAX_DELAY_MIN):
        assert process_flights(spark, [flight_row(ArrDelay=str(delay))]).first().is_valid

    for delay in (MIN_DELAY_MIN - 1, MAX_DELAY_MIN + 1):
        result = process_flights(spark, [flight_row(ArrDelay=str(delay))]).first()
        assert "delay_out_of_range" in result.reject_reason


@pytest.mark.parametrize("elapsed", ["-60", None])
def test_invalid_elapsed_flagged(spark, elapsed):
    row = utc_row(spark, CRSElapsedTime=elapsed)

    assert row.is_valid is True
    assert row.scheduled_elapsed_valid is False
    assert row.scheduled_arrival_utc is None
    assert row.actual_arrival_utc is None


def test_cancelled_flight_missing_times(spark):
    df = process_flights(
        spark,
        [
            flight_row(
                Cancelled="1",
                DepDelay=None,
                ArrDelay=None,
                CRSElapsedTime=None,
            )
        ],
    )

    row = df.first()

    assert row.is_valid is True
    assert row.arrival_delayed_15 is None


def test_negative_delay_is_preserved(spark):
    df = process_flights(spark, [flight_row(DepDelay="-5", ArrDelay="-15")])
    row = df.first()

    assert row.is_valid is True
    assert row.departure_delay == -5.0
    assert row.arrival_delay == -15.0
    assert row.arrival_delayed_15 == 0


def test_midnight_2400(spark):
    row = utc_row(
        spark,
        FlightDate="2025-07-24",
        _source_file="flights_2025_7.csv",
        CRSDepTime="2400",
    )

    assert row.is_valid is True
    assert row.scheduled_departure == 2400
    assert row.departure_hour == 0

    assert str(row.scheduled_departure_local) == ("2025-07-25 00:00:00")

    assert str(row.scheduled_departure_utc) == ("2025-07-25 04:00:00")


def test_red_eye_crosses_midnight_in_utc(spark):
    row = utc_row(
        spark,
        origin_tz="America/Los_Angeles",
        destination_tz="America/New_York",
        Origin="LAX",
        Dest="JFK",
        FlightDate="2025-01-15",
        CRSDepTime="2230",
        CRSArrTime="0650",
        CRSElapsedTime="320",
        DepTime="2240",
        ArrTime="0715",
        DepDelay="10",
        ArrDelay="25",
    )

    assert str(row.scheduled_departure_utc) == ("2025-01-16 06:30:00")

    assert str(row.scheduled_arrival_utc) == ("2025-01-16 11:50:00")

    assert str(row.actual_departure_utc) == ("2025-01-16 06:40:00")

    assert str(row.actual_arrival_utc) == ("2025-01-16 12:15:00")

    assert row.scheduled_arrival_consistent is True
    assert row.actual_departure_consistent is True
    assert row.actual_arrival_consistent is True


def test_cancelled_flight_has_no_actual_utc(spark):
    row = utc_row(spark, Cancelled="1", DepDelay=None, ArrDelay=None, DepTime=None, ArrTime=None)

    assert row.is_valid is True
    assert row.scheduled_departure_utc is not None
    assert row.actual_departure_utc is None
    assert row.actual_arrival_utc is None

    assert row.actual_departure_consistent is None
    assert row.actual_arrival_consistent is None


def test_departure_delay_crosses_midnight(spark):
    row = utc_row(spark, FlightDate="2025-01-15", CRSDepTime="2350", DepDelay="30", DepTime="0020")

    assert row.actual_departure_utc == "2025-01-16 05:20:00"
    assert row.actual_departure_consistent is True


def test_silver_preserves_bronze_lineage(spark):
    df = process_flights(spark, [flight_row()])
    row = df.first()

    assert row._source_file == "flights_2025_1.csv"
    assert row._ingestion_time == "2025-01-02T00:00:00+00:00"
    assert row._run_id == "test-bronze-run"


def test_drop_duplicates_ignores_lineage(spark):
    df = bronze_frame(
        spark,
        [
            flight_row(),
            flight_row(_run_id="rerun"),
            flight_row(DepDelay="7"),
        ],
    )

    assert drop_duplicates(df).count() == 2


def test_identity_conflicts(spark):
    df = process_flights(spark, [flight_row(), flight_row(DepDelay="7")])

    assert duplicate_keys(df).first()["extra_rows"] == 1


def test_plan_partitions(tmp_path):
    for month in (1, 2):
        folder = tmp_path / "flights" / "year=2025" / f"month={month}"
        folder.mkdir(parents=True)
        (folder / "part-00000.parquet").write_bytes(b"test data")

    manifests = {
        "2025-01": {"checksum_sha256": "aaa"},
        "2025-02": {"checksum_sha256": "bbb-revised"},
        "2025-03": {"checksum_sha256": "ccc"},
    }

    previous = {
        "2025-01": {"source_checksum": "aaa"},
        "2025-02": {"source_checksum": "bbb"},
    }

    process, reuse = plan_partitions(manifests, previous, tmp_path)

    assert reuse == ["2025-01"]
    assert process == ["2025-02", "2025-03"]

    assert plan_partitions(manifests, {}, None) == (list(manifests), [])

    # A missing Parquet file must trigger reprocessing.
    (tmp_path / "flights" / "year=2025" / "month=1" / "part-00000.parquet").unlink()

    assert plan_partitions(manifests, previous, tmp_path) == (
        list(manifests),
        [],
    )


def test_month_is_rebuilt_when_its_weather_partition_is_missing(tmp_path):
    flights = tmp_path / "flights" / "year=2025" / "month=1"
    flights.mkdir(parents=True)
    (flights / "part-00000.parquet").write_bytes(b"test data")

    manifests = {"2025-01": {"checksum_sha256": "aaa"}}
    weather = {"2025-01": {"checksum_sha256": "www"}}
    previous = {
        "2025-01": {
            "source_checksum": "aaa",
            "weather_checksum": "www",
        }
    }

    assert plan_partitions(manifests, previous, tmp_path, weather) == (
        ["2025-01"],
        [],
    )

    folder = tmp_path / "weather" / "year=2025" / "month=1"
    folder.mkdir(parents=True)

    # Empty weather folder must not be reused.
    assert plan_partitions(manifests, previous, tmp_path, weather) == (
        ["2025-01"],
        [],
    )

    parquet = folder / "part-00000.parquet"
    parquet.write_bytes(b"test data")

    assert plan_partitions(manifests, previous, tmp_path, weather) == (
        [],
        ["2025-01"],
    )

    no_weather = {
        "2025-01": {
            "source_checksum": "aaa",
            "weather_checksum": None,
        }
    }

    parquet.unlink()
    folder.rmdir()

    assert plan_partitions(manifests, no_weather, tmp_path, {}) == (
        [],
        ["2025-01"],
    )


def test_aircraft_cancellation_and_taxi_columns(spark):
    rows = {
        r.flight_number: r
        for r in process_flights(
            spark,
            [
                flight_row(
                    Flight_Number_Reporting_Airline="1", Tail_Number=" n123aa ", TaxiOut="18"
                ),
                flight_row(Flight_Number_Reporting_Airline="2", Tail_Number="", TaxiOut="-4"),
                flight_row(
                    Flight_Number_Reporting_Airline="3",
                    Cancelled="1",
                    CancellationCode="B",
                    DepDelay=None,
                    ArrDelay=None,
                ),
                flight_row(
                    Flight_Number_Reporting_Airline="4",
                    Cancelled="1",
                    CancellationCode="X",
                    DepDelay=None,
                    ArrDelay=None,
                ),
                flight_row(Flight_Number_Reporting_Airline="5", CancellationCode="B"),
            ],
        ).collect()
    }

    assert rows[1].tail_number == "N123AA" and rows[1].taxi_out_min == 18.0
    assert rows[2].tail_number is None and rows[2].taxi_out_min is None
    assert rows[3].cancellation_reason == "weather"
    assert rows[4].cancellation_reason is None
    assert rows[5].cancellation_reason is None
    assert all(r.is_valid for r in rows.values())


def test_rejection_rule_names(spark):
    from silver.flights import REJECT_REASONS, rules

    assert [reason for _, reason in rules()] == REJECT_REASONS
    assert len(set(REJECT_REASONS)) == len(REJECT_REASONS)


def test_bronze_months_with_different_columns_are_merged(spark, tmp_path):
    from silver.clean import read_bronze

    january = spark.createDataFrame(
        [("AA", "old")], "Reporting_Airline string, DroppedLater string"
    )
    february = spark.createDataFrame([("DL", "new")], "Reporting_Airline string, AddedLater string")
    january.write.parquet(str(tmp_path / "flights" / "period=2025-01"))
    february.write.parquet(str(tmp_path / "flights" / "period=2025-02"))

    rows = {
        r.Reporting_Airline: r
        for r in read_bronze(spark, tmp_path, "flights", ["2025-01", "2025-02"]).collect()
    }

    assert rows["AA"].DroppedLater == "old" and rows["AA"].AddedLater is None
    assert rows["DL"].AddedLater == "new" and rows["DL"].DroppedLater is None


def test_airport_enrichment_preserves_flights(spark):
    flights = process_flights(
        spark,
        [
            flight_row(Origin="JFK", Dest="LAX"),
            flight_row(Origin="XWA", Dest="LAX"),
        ],
    )

    airports = airport_lookup(
        spark,
        [
            airport_row("JFK", "John F Kennedy Airport"),
            airport_row("LAX", "Los Angeles Airport"),
        ],
    )

    result = add_airports(flights, airports)

    assert result.count() == 2

    unmatched = result.filter(F.col("origin_airport_name").isNull())
    assert unmatched.count() == 1
    assert unmatched.first().origin == "XWA"


def test_ambiguous_airport_codes_are_excluded(spark):
    airports = airport_lookup(
        spark,
        [
            airport_row("JFK", "Airport A"),
            airport_row("JFK", "Airport B"),
            airport_row("LAX", "Los Angeles Airport"),
        ],
    )

    assert airports.filter(F.col("iata") == "JFK").count() == 0
    assert airports.filter(F.col("iata") == "LAX").count() == 1


def test_invalid_airport_coordinates(spark):
    airports = airport_lookup(
        spark,
        [
            airport_row("AAA", "Valid Airport", "40", "-73"),
            airport_row("BBB", "Invalid Airport", "120", "-73"),
        ],
    )

    assert airports.count() == 1
    assert airports.first().iata == "AAA"


def test_airport_overrides_file_is_valid():
    from silver.airports import (
        AIRPORT_OVERRIDES,
        check_unique_airports,
        read_airport_overrides,
    )

    rows = read_airport_overrides(AIRPORT_OVERRIDES)

    assert rows
    check_unique_airports(rows)

    with pytest.raises(ValueError, match="Duplicate airport codes"):
        check_unique_airports([*rows, rows[0]])


def test_us_territories(spark):
    airports = airport_lookup(
        spark,
        [
            ("SJU", "San Juan", "Puerto Rico", "18.4", "-66.0", "America/Puerto_Rico"),
            ("JFK", "New York", "United States", "40.6", "-73.8", "America/New_York"),
        ],
    )
    rows = {r.iata: r for r in airports.collect()}

    assert rows["SJU"].country == "United States" and rows["SJU"].territory == "Puerto Rico"
    assert rows["JFK"].country == "United States" and rows["JFK"].territory is None

    flights = add_airports(process_flights(spark, [flight_row(Origin="SJU", Dest="JFK")]), airports)
    row = flights.first()
    assert row.origin_country == row.destination_country == "United States"
    assert row.origin_territory == "Puerto Rico" and row.destination_territory is None


def test_distance_consistency(spark):
    from silver.airports import add_distance_check

    airports = airport_lookup(
        spark,
        [
            ("JFK", "New York", "United States", "40.6413", "-73.7781", "America/New_York"),
            ("LAX", "Los Angeles", "United States", "33.9416", "-118.4085", "America/Los_Angeles"),
        ],
    )
    flights = process_flights(
        spark,
        [
            flight_row(Flight_Number_Reporting_Airline="1", Distance="2475"),
            flight_row(Flight_Number_Reporting_Airline="2", Distance="2469"),  # Within tolerance.
            flight_row(Flight_Number_Reporting_Airline="3", Distance="1200"),
        ],
    )
    rows = {
        r.flight_number: r for r in add_distance_check(add_airports(flights, airports)).collect()
    }

    assert rows[1].great_circle_miles == pytest.approx(2475, abs=5)
    assert rows[1].great_circle_miles == rows[2].great_circle_miles == rows[3].great_circle_miles
    assert rows[1].distance_consistent is True and rows[2].distance_consistent is True
    assert rows[3].distance_consistent is False


def test_row_reconciliation():
    from silver.clean import duplicates_removed

    assert duplicates_removed("2025-01", 100, 97, 1, duplicates=2) == 2
    assert duplicates_removed("2025-01", 100, 99, 1, duplicates=0) == 0

    with pytest.raises(RuntimeError, match="Unexpected extra rows"):
        duplicates_removed("2025-01", 100, 105, 0, duplicates=0)

    with pytest.raises(RuntimeError, match="1 Bronze rows are not accounted for"):
        duplicates_removed("2025-01", 100, 97, 1, duplicates=1)
