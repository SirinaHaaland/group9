import contextlib
import io
import json
import statistics
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from common import config
from common.config import spark_session
from common.publish import current_run

DATA_DIR = config.data_dir()
PERF_DIR = config.log_dir("performance")


def plan(df):
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        df.explain(mode="formatted")
    return buffer.getvalue()


def benchmark_dataframe(df, repeats=5):
    df.write.format("noop").mode("overwrite").save()  # Warm-up.
    times = []
    for _ in range(repeats):
        start = time.perf_counter()
        df.write.format("noop").mode("overwrite").save()
        times.append(time.perf_counter() - start)
    return statistics.median(times)


def plan_line(text, word):
    return next((line.strip(" :+-") for line in text.splitlines() if word in line), "not found")


def join_flights(flights, airports, use_broadcast):
    origin = airports.select(
        F.col("iata").alias("origin"), F.col("airport_name").alias("origin_name")
    )
    destination = airports.select(
        F.col("iata").alias("destination"), F.col("airport_name").alias("destination_name")
    )
    if use_broadcast:
        origin, destination = F.broadcast(origin), F.broadcast(destination)
    return flights.join(origin, "origin", "left").join(destination, "destination", "left")


def main():
    spark = spark_session("DAT535-Query-Plans")

    try:
        silver_run = current_run(DATA_DIR / "silver")
        silver = spark.read.parquet(str(silver_run / "flights"))
        airports = spark.read.parquet(str(silver_run / "airports")).cache()
        airports.count()

        flights = silver.select("flight_date", "airline", "origin", "destination", "arrival_delay")

        broadcast = join_flights(flights, airports, use_broadcast=True)
        broadcast_plan = plan(broadcast)
        broadcast_seconds = benchmark_dataframe(broadcast)
        broadcast_rows = broadcast.count()

        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")
        sort_merge = join_flights(flights, airports, use_broadcast=False)
        sort_merge_plan = plan(sort_merge)
        sort_merge_seconds = benchmark_dataframe(sort_merge)
        sort_merge_rows = sort_merge.count()
        spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")
        spark.conf.unset("spark.sql.adaptive.autoBroadcastJoinThreshold")

        if broadcast_rows != sort_merge_rows:
            raise RuntimeError(f"join results differ: {broadcast_rows} vs {sort_merge_rows}")

        july = silver.filter(F.col("month") == 7).agg(F.avg("arrival_delay"))
        july_plan = plan(july)

        narrow_plan = plan(silver.select("airline", "arrival_delay"))

        # Stop if the plans do not show the pruning the results report.
        if "month" not in plan_line(july_plan, "PartitionFilters"):
            raise RuntimeError("no partition filter on month in the plan")
        if "struct<airline:string,arrival_delay:double>" not in plan_line(
            narrow_plan, "ReadSchema"
        ):
            raise RuntimeError("ReadSchema holds more than the two selected columns")

        def one_airline():
            return silver.filter(F.col("airline") == "HA").agg(
                F.avg("arrival_delay"), F.avg("departure_delay"), F.count("*")
            )

        one_airline_plan = plan(one_airline())
        pushdown_seconds = benchmark_dataframe(one_airline(), repeats=9)
        spark.conf.set("spark.sql.parquet.filterPushdown", "false")
        no_pushdown_seconds = benchmark_dataframe(one_airline(), repeats=9)
        spark.conf.unset("spark.sql.parquet.filterPushdown")

        def sizes(column):
            counts = silver.groupBy(column).count().collect()
            return sorted((row["count"], str(row[column])) for row in counts)

        month_counts = silver.groupBy("year", "month").count().collect()
        months = sorted(row["count"] for row in month_counts)
        airline_sizes, airport_sizes = sizes("airline"), sizes("origin")
        total = sum(months)
        top10_airports = sum(count for count, _ in airport_sizes[-10:])

        last = silver.agg(F.max(F.col("year") * 100 + F.col("month"))).first()[0]
        one_month = silver.filter(
            (F.col("year") == last // 100)
            & (F.col("month") == last % 100)
            & (F.col("flight_status") == "completed")
        )
        month_rows = one_month.count()

        def with_dataframe():
            rows = one_month.groupBy("airline").agg(F.avg("arrival_delay").alias("delay")).collect()
            return {row["airline"]: round(row["delay"], 6) for row in rows}

        def with_rdd():
            delays = one_month.select("airline", "arrival_delay").rdd
            pairs = delays.map(lambda row: (row[0], (row[1], 1)))
            sums = pairs.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1])).collect()
            return {
                airline: round(delay_sum / flights, 6) for airline, (delay_sum, flights) in sums
            }

        def benchmark_function(function, repeats=3):
            result, times = function(), []
            for _ in range(repeats):
                start = time.perf_counter()
                result = function()
                times.append(time.perf_counter() - start)
            return result, statistics.median(times)

        dataframe_result, dataframe_seconds = benchmark_function(with_dataframe)
        rdd_result, rdd_seconds = benchmark_function(with_rdd)

        if dataframe_result != rdd_result:
            raise RuntimeError("RDD and DataFrame results differ")

        silver_columns = len(silver.columns)

        runtime = {
            "spark_version": spark.version,
            "spark_master": spark.sparkContext.master,
            "default_parallelism": spark.sparkContext.defaultParallelism,
            "driver_memory": spark.sparkContext.getConf().get("spark.driver.memory"),
            "executor_memory": spark.sparkContext.getConf().get("spark.executor.memory"),
            "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
            "adaptive_execution": spark.conf.get("spark.sql.adaptive.enabled"),
        }
    finally:
        spark.stop()

    smallest_airline, largest_airline = airline_sizes[0], airline_sizes[-1]
    median_airport, largest_airport = airport_sizes[len(airport_sizes) // 2], airport_sizes[-1]
    period = f"{last // 100}-{last % 100:02d}"

    experiments = [
        {
            "experiment": "1. Broadcast join",
            "compared": "Broadcast vs sort-merge airport join",
            "result": f"{broadcast_seconds:.2f} s against {sort_merge_seconds:.2f} s, same row count",
            "detail": (
                f"{plan_line(broadcast_plan, 'BroadcastHashJoin')} / "
                f"{plan_line(sort_merge_plan, 'SortMergeJoin')}, {broadcast_rows:,} rows in both"
            ),
        },
        {
            "experiment": "2. Partition pruning",
            "compared": "filter month = 7",
            "result": "Partition filter confirmed",
            "detail": plan_line(july_plan, "PartitionFilters"),
        },
        {
            "experiment": "3. Column pruning",
            "compared": f"2 of {silver_columns} Silver columns selected",
            "result": "ReadSchema contains the selected columns",
            "detail": plan_line(narrow_plan, "ReadSchema"),
        },
        {
            "experiment": "4. Filter pushdown",
            "compared": "filter airline = 'HA', pushdown on vs off",
            "result": f"{pushdown_seconds:.3f} s against {no_pushdown_seconds:.3f} s",
            "detail": plan_line(one_airline_plan, "PushedFilters"),
        },
        {
            "experiment": "5. Data skew",
            "compared": "rows per key, largest / smallest",
            "result": (
                f"months {months[-1] / months[0]:.2f}, "
                f"airlines {largest_airline[0] / smallest_airline[0]:.1f}, "
                f"top 10 airports have {100 * top10_airports / total:.1f} % of flights"
            ),
            "detail": (
                f"{len(months)} months from {months[0]:,} to {months[-1]:,} rows. "
                f"{len(airline_sizes)} airlines from {smallest_airline[1]} {smallest_airline[0]:,} "
                f"to {largest_airline[1]} {largest_airline[0]:,}. "
                f"{len(airport_sizes)} airports, median {median_airport[0]:,}, "
                f"largest {largest_airport[1]} {largest_airport[0]:,}"
            ),
        },
        {
            "experiment": "6. RDD vs DataFrame",
            "compared": f"average arrival delay per airline, {period}",
            "result": f"DataFrame {dataframe_seconds:.2f} s, RDD {rdd_seconds:.2f} s, matching aggregates",
            "detail": f"{month_rows:,} completed flights, {len(rdd_result)} airlines",
        },
    ]

    provenance = {
        "measured_utc": datetime.now(UTC).isoformat(timespec="seconds"),
        "silver_run_id": silver_run.name,
        "spark_runtime": runtime,
        "timing": "Median: 5 timed runs. 9 for pushdown, 3 for RDD comparison. One warm-up",
    }

    lines = ["DAT535 - Spark query measurements"]
    lines += [f"{name}: {value}" for name, value in provenance.items()]
    for row in experiments:
        lines += ["", f"{row['experiment']} ({row['compared']})", f"   {row['result']}"]
        if row["detail"]:
            lines.append(f"   {row['detail']}")
    lines += ["", "Saved: query_summary.json", ""]
    summary = "\n".join(lines)

    PERF_DIR.mkdir(parents=True, exist_ok=True)
    (PERF_DIR / "query_summary.json").write_text(
        json.dumps({**provenance, "experiments": experiments}, indent=2)
    )
    print(summary)


if __name__ == "__main__":
    main()
