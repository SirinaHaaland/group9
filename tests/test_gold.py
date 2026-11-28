import pytest
from helpers import flight_row, process_flights
from pyspark.sql import functions as F

from gold.aggregate import check_silver_run_id, validate_gold
from gold.tables import (
    airline_windows,
    daily_windows,
    performance_metrics,
)


def test_gold_rates(spark):
    flights = process_flights(
        spark,
        [
            flight_row(Flight_Number_Reporting_Airline="100", ArrDelay="20"),
            flight_row(Flight_Number_Reporting_Airline="101", ArrDelay="-5"),
            flight_row(Flight_Number_Reporting_Airline="102", Cancelled="1", ArrDelay=None),
            flight_row(Flight_Number_Reporting_Airline="103", Diverted="1", ArrDelay=None),
        ],
    )

    gold = performance_metrics(flights, ["airline"])
    row = gold.first()

    assert row.total_flights == 4
    assert row.completed_flights == 2
    assert row.cancelled_flights == 1
    assert row.diverted_flights == 1

    assert row.cancellation_rate_pct == 25.0

    assert row.arrival_delay_rate_pct == 50.0

    assert row.avg_arrival_delay_minutes == pytest.approx(7.5)

    validate_gold(gold, {"total_flights": 4}, "test_gold_rates")


def test_gold_with_no_completed_flights(spark):
    flights = process_flights(spark, [flight_row(Cancelled="1", ArrDelay=None)])

    row = performance_metrics(flights, ["airline"]).first()

    assert row.completed_flights == 0
    assert row.cancellation_rate_pct == 100.0
    assert row.arrival_delay_rate_pct is None


def test_gold_reconciliation_detects_wrong_totals(spark):
    flights = process_flights(
        spark,
        [
            flight_row(ArrDelay="20"),
            flight_row(Flight_Number_Reporting_Airline="101", Cancelled="1", ArrDelay=None),
        ],
    )

    gold = performance_metrics(flights, ["airline"])

    wrong_expected = {
        "total_flights": 2,
        "cancelled_flights": 0,
    }

    with pytest.raises(RuntimeError, match="cancelled_flights"):
        validate_gold(gold, wrong_expected, "reconciliation_test")


def test_gold_validation_error_details(spark):
    flights = process_flights(spark, [flight_row(ArrDelay="20"), flight_row(Origin="ORD")])
    gold = performance_metrics(flights, ["origin"]).withColumn(
        "arrival_delayed_15_flights",
        F.when(F.col("origin") == "ORD", 5).otherwise(F.col("arrival_delayed_15_flights")),
    )

    with pytest.raises(RuntimeError) as error:
        validate_gold(gold, {"total_flights": 2}, "broken_table")

    message = str(error.value)
    assert "broken_table: 1 invalid aggregate rows" in message
    assert "ORD: arrival_delayed_15_flights is higher than completed_flights" in message
    assert "JFK" not in message


def test_missing_cancellation_rate_is_invalid(spark):
    flights = process_flights(spark, [flight_row(ArrDelay="20")])
    gold = performance_metrics(flights, ["origin"]).withColumn(
        "cancellation_rate_pct", F.lit(None).cast("double")
    )

    with pytest.raises(RuntimeError, match="cancellation_rate_pct is missing"):
        validate_gold(gold, {"total_flights": 1}, "broken_table")


@pytest.mark.parametrize(
    "column,value",
    [
        ("arrival_delayed_15_flights", None),
        ("diverted_flights", -1),
    ],
)
def test_missing_or_negative_count_is_invalid(spark, column, value):
    flights = process_flights(spark, [flight_row(ArrDelay="20")])
    gold = performance_metrics(flights, ["origin"]).withColumn(column, F.lit(value).cast("long"))
    if value is not None:
        gold = gold.withColumn("total_flights", F.col("total_flights") + value)

    with pytest.raises(RuntimeError, match=f"{column} is missing or negative"):
        validate_gold(gold, {}, "broken_table")


def test_inconsistent_gold_rate(spark):
    flights = process_flights(
        spark,
        [
            flight_row(ArrDelay="20"),
            flight_row(Flight_Number_Reporting_Airline="101", ArrDelay="0"),
        ],
    )
    gold = performance_metrics(flights, ["origin"])
    assert gold.first().arrival_delay_rate_pct == 50.0

    wrong = gold.withColumn("arrival_delay_rate_pct", F.lit(35.0))
    with pytest.raises(RuntimeError, match="arrival_delay_rate_pct does not match counts"):
        validate_gold(wrong, {"total_flights": 2}, "broken_table")

    wrong = gold.withColumn("cancellation_rate_pct", F.lit(10.0))
    with pytest.raises(RuntimeError, match="cancellation_rate_pct does not match counts"):
        validate_gold(wrong, {"total_flights": 2}, "broken_table")


def test_duplicate_gold_groups(spark):
    first = process_flights(spark, [flight_row(ArrDelay="20")])
    second = process_flights(spark, [flight_row(Flight_Number_Reporting_Airline="101")])
    split = performance_metrics(first, ["origin"]).unionByName(
        performance_metrics(second, ["origin"])
    )

    with pytest.raises(RuntimeError, match="Duplicate groups"):
        validate_gold(split, {"total_flights": 2}, "broken_table")


def test_airline_punctuality_rank(spark):
    flights = process_flights(
        spark,
        [
            flight_row(Reporting_Airline="AA", ArrDelay="30"),
            flight_row(Reporting_Airline="AA", ArrDelay="45"),
            flight_row(Reporting_Airline="DL", ArrDelay="0"),
            flight_row(Reporting_Airline="DL", ArrDelay="-3"),
            flight_row(
                Reporting_Airline="UA",
                Cancelled="1",
                DepDelay=None,
                ArrDelay=None,
            ),
        ],
    )

    rows = {
        r.airline: r
        for r in airline_windows(
            performance_metrics(flights, ["year", "month", "airline"])
        ).collect()
    }

    assert rows["DL"].punctuality_rank == 1
    assert rows["AA"].punctuality_rank == 2
    assert rows["UA"].punctuality_rank == 3
    assert rows["UA"].arrival_delay_rate_pct is None
    assert {r.airlines_in_month for r in rows.values()} == {3}


def test_rolling_7_days(spark):
    flights = process_flights(
        spark,
        [
            flight_row(
                FlightDate=f"2025-01-{day:02d}",
                ArrDelay="20" if day == 1 else "0",
            )
            for day in range(1, 9)
        ],
    )

    rows = {
        r.flight_date.day: r
        for r in daily_windows(performance_metrics(flights, ["flight_date"])).collect()
    }

    assert rows[1].days_in_window == 1
    assert rows[1].arrival_delay_rate_7d_pct == 100.0

    assert rows[7].days_in_window == 7
    assert rows[7].arrival_delay_rate_7d_pct == pytest.approx(14.29)

    assert rows[8].days_in_window == 7
    assert rows[8].arrival_delay_rate_7d_pct == 0.0
    assert rows[8].cancellation_rate_7d_pct == 0.0

    flights = process_flights(
        spark,
        [flight_row(FlightDate=f"2025-01-{day:02d}", ArrDelay="20") for day in (1, 2)]
        + [flight_row(FlightDate="2025-01-09", ArrDelay="0")],
    )

    rows = {
        r.flight_date.day: r
        for r in daily_windows(performance_metrics(flights, ["flight_date"])).collect()
    }

    assert rows[2].days_in_window == 2
    assert rows[9].days_in_window == 1
    assert rows[9].arrival_delay_rate_7d_pct == 0.0


def test_mixed_silver_runs(spark):
    def rows(*run_ids):
        return spark.createDataFrame(
            [(2025, 1, run_id) for run_id in run_ids], "year int, month int, _silver_run_id string"
        )

    expected = {"2025-01": "run-a"}
    check_silver_run_id(rows("run-a", "run-a"), expected)

    for df in (rows("run-a", "run-b"), rows("run-a", None)):
        with pytest.raises(RuntimeError, match="Unexpected Silver run IDs"):
            check_silver_run_id(df, expected)


def test_airline_lag_and_ytd(spark):
    def flight(date, late, cancelled="0"):
        year, month = int(date[:4]), int(date[5:7])
        return flight_row(
            FlightDate=date,
            _source_file=f"flights_{year}_{month}.csv",
            ArrDelay=None if cancelled == "1" else ("30" if late else "0"),
            DepDelay=None if cancelled == "1" else "0",
            Cancelled=cancelled,
        )

    flights = process_flights(
        spark,
        [
            flight("2024-12-05", late=True),
            flight("2024-12-06", late=False, cancelled="1"),
            flight("2025-01-05", late=True),
            flight("2025-01-06", late=False),
            flight("2025-01-07", late=False, cancelled="1"),
            flight("2025-02-05", late=False),
            flight("2025-02-06", late=False, cancelled="1"),
            flight("2025-04-05", late=True),
        ],
    )

    rows = {
        (r.year, r.month): r
        for r in airline_windows(
            performance_metrics(flights, ["year", "month", "airline"])
        ).collect()
    }

    assert rows[(2025, 1)].previous_month_delay_rate_pct == 100.0
    assert rows[(2025, 1)].delay_rate_change_pts == -50.0
    assert rows[(2025, 1)].cancellations_ytd == 1

    assert rows[(2025, 2)].previous_month_delay_rate_pct == 50.0
    assert rows[(2025, 2)].cancellations_ytd == 2

    assert rows[(2025, 4)].previous_month_delay_rate_pct is None
    assert rows[(2025, 4)].delay_rate_change_pts is None
    assert rows[(2025, 4)].cancellations_ytd == 2

    assert rows[(2024, 12)].previous_month_delay_rate_pct is None
    assert rows[(2024, 12)].cancellations_ytd == 1


def test_reported_delay_cause_shares(spark):
    from gold.tables import cause_shares

    flights = process_flights(
        spark,
        [
            flight_row(
                ArrDelay="40",
                CarrierDelay="30",
                WeatherDelay="10",
                NASDelay="0",
                SecurityDelay="0",
                LateAircraftDelay="0",
            ),
            flight_row(
                Flight_Number_Reporting_Airline="101",
                ArrDelay="20",
                CarrierDelay="0",
                WeatherDelay="0",
                NASDelay="20",
                SecurityDelay="0",
                LateAircraftDelay="0",
            ),
            flight_row(Flight_Number_Reporting_Airline="102", ArrDelay="0"),
        ],
    )

    row = cause_shares(
        performance_metrics(flights, ["year", "month", "airline"], causes=True)
    ).first()

    assert row.reported_delay_minutes == 60.0
    assert row.carrier_share_pct == 50.0
    assert row.nas_share_pct == pytest.approx(33.33)
    assert row.security_share_pct == 0.0


def test_cancellation_reasons_and_taxi_in_gold(spark):
    flights = process_flights(
        spark,
        [
            flight_row(Flight_Number_Reporting_Airline="1", TaxiOut="10"),
            flight_row(Flight_Number_Reporting_Airline="2", TaxiOut="30"),
            flight_row(
                Flight_Number_Reporting_Airline="3",
                Cancelled="1",
                CancellationCode="B",
                DepDelay=None,
                ArrDelay=None,
                TaxiOut=None,
            ),
            flight_row(
                Flight_Number_Reporting_Airline="4",
                Cancelled="1",
                CancellationCode="A",
                DepDelay=None,
                ArrDelay=None,
                TaxiOut=None,
            ),
        ],
    )

    row = performance_metrics(flights, ["airline"], causes=True).first()

    assert row.cancelled_flights == 2
    assert row.cancelled_weather == 1 and row.cancelled_airline == 1
    assert row.cancelled_air_traffic_system == 0
    assert row.avg_taxi_out_minutes == 20.0


def test_weather_at_both_ends_uses_the_right_denominators(spark):
    from pyspark.sql import functions as F

    from gold.tables import weather_origin_destination

    cancelled = {"Cancelled": "1", "DepDelay": None, "ArrDelay": None}
    flights = (
        process_flights(
            spark,
            [
                flight_row(Flight_Number_Reporting_Airline="1", ArrDelay="40"),
                flight_row(Flight_Number_Reporting_Airline="2", ArrDelay="0"),
                flight_row(Flight_Number_Reporting_Airline="3", CancellationCode="B", **cancelled),
                flight_row(Flight_Number_Reporting_Airline="4", CancellationCode="A", **cancelled),
            ],
        )
        .withColumn("origin_weather", F.lit("fair"))
        .withColumn(
            "destination_weather",
            F.when(F.col("flight_number") == 4, "fair").otherwise("snow or ice"),
        )
    )
    groups = ["year", "month", "origin_weather", "destination_weather"]
    table = weather_origin_destination(performance_metrics(flights, groups, causes=True))
    rows = {r.destination_weather: r for r in table.collect()}

    snow = rows["snow or ice"]
    assert (snow.total_flights, snow.completed_flights, snow.cancelled_flights) == (3, 2, 1)
    assert snow.arrival_delay_rate_pct == 50.0  # 1 of the 2 completed flights.
    assert snow.cancellation_rate_pct == pytest.approx(33.33)  # 1 of the 3 scheduled flights.
    assert snow.cancelled_reported_as_weather == 1

    assert rows["fair"].cancelled_reported_as_weather == 0  # Cancelled, but reported as airline.
    assert rows["fair"].arrival_delay_rate_pct is None  # No completed flight.
    validate_gold(table, {"total_flights": 4}, "weather_origin_destination")


def test_gold_outputs_present(tmp_path):
    from gold.aggregate import gold_outputs_present

    tables = [
        "airline_performance",
        "reported_reasons",
        "airport_performance",
        "weekday_hour_performance",
        "daily_trends",
        "weather_at_origin",
        "weather_origin_destination",
    ]

    manifest = {"datasets": {name: {"path": name} for name in tables}}

    assert not gold_outputs_present(tmp_path, manifest)

    for name in tables:
        folder = tmp_path / name
        folder.mkdir()
        (folder / "part-00000.parquet").write_bytes(b"test data")

    assert gold_outputs_present(tmp_path, manifest)

    (tmp_path / tables[0] / "part-00000.parquet").unlink()

    assert not gold_outputs_present(tmp_path, manifest)
