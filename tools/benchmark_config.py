import argparse
import csv
import itertools
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]

DEFAULTS = {
    "batch": 6,
    "shuffle": 16,
    "executor": "2g",
    "driver": "2g",
}

OPTIONS = {
    "batch": [1, 3, 6, 12],
    "shuffle": [4, 8, 16, 32, 64],
    "executor": ["1g", "2g", "3g"],
    "driver": ["2g"],
}

ENV_KEYS = {
    "batch": "DAT535_BATCH_MONTHS",
    "shuffle": "DAT535_SHUFFLE_PARTITIONS",
    "executor": "DAT535_EXECUTOR_MEMORY",
    "driver": "DAT535_DRIVER_MEMORY",
}

MIN_FREE_GB = 4

QUALITY_FIELDS = [
    "source_records",
    "accepted_records",
    "rejected_records",
    "duplicates_removed",
    "identity_conflicts",
    "enriched_records",
    "unmatched_origin_records",
    "unmatched_destination_records",
    "missing_utc",
    "missing_origin_weather",
    "missing_destination_weather",
    "scheduled_arrival_mismatches",
    "actual_departure_mismatches",
    "actual_arrival_mismatches",
    "flight_totals",
    "rejection_reasons",
]


def read_json(path):
    return json.loads(path.read_text())


def write_json(path, payload):
    path.write_text(json.dumps(payload, indent=2))


def check_disk(path):
    free_gb = shutil.disk_usage(path).free / (1024**3)

    print(f"Available disk space: {free_gb:.2f} GiB", flush=True)

    if free_gb < MIN_FREE_GB:
        raise RuntimeError(
            f"Not enough disk space: {free_gb:.2f} GiB available. "
            f"Minimum required: {MIN_FREE_GB} GiB."
        )


def check_source(source):
    bronze = source / "bronze"
    manifests = bronze / "manifests"

    if not manifests.is_dir():
        raise RuntimeError(f"No Bronze manifests found in {source}")

    flights = {path.name for path in manifests.glob("flights_*.json")}

    weather = {path.name for path in manifests.glob("weather_*.json")}

    expected_flights = {f"flights_2025_{month:02d}.json" for month in range(1, 13)}

    expected_weather = {f"weather_2025_{month:02d}.json" for month in range(1, 13)}

    if flights != expected_flights:
        raise RuntimeError("Expected exactly 12 flight manifests from 2025.")

    if weather != expected_weather:
        raise RuntimeError("Expected exactly 12 weather manifests from 2025.")

    if not (manifests / "airports.json").is_file():
        raise RuntimeError("Missing airport manifest.")

    print("Bronze source verified: January-December 2025")


def quality_signature(report):
    return {
        **{key: report[key] for key in QUALITY_FIELDS},
        "quality_measures": report["quality_gate"]["measures"],
        "periods": sorted(report["partitions"]),
    }


def save_results(results, log_dir):
    ranked = sorted(
        results,
        key=lambda result: (
            result["status"] != "success",
            result.get("silver_seconds", float("inf")),
        ),
    )

    write_json(
        log_dir / "configuration_benchmark.json",
        ranked,
    )

    columns = [
        "number",
        "batch",
        "shuffle",
        "executor",
        "driver",
        "silver_seconds",
        "wall_seconds",
        "status",
        "accepted",
        "rejected",
        "duplicates",
        "missing_origin_weather",
        "missing_destination_weather",
        "months",
        "log_file",
        "error",
    ]

    with (log_dir / "configuration_benchmark.csv").open("w", newline="") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=columns,
            extrasaction="ignore",
        )

        writer.writeheader()
        writer.writerows(ranked)


def clean_previous_output(work_dir):
    silver_dir = work_dir / "silver"

    if silver_dir.is_symlink():
        raise RuntimeError("Unexpected symbolic link in Silver output.")

    if silver_dir.exists():
        shutil.rmtree(silver_dir)

    last_run = work_dir / "logs" / "last_run.json"
    last_run.unlink(missing_ok=True)


def benchmark(settings, work_dir, log_dir, master, number):
    clean_previous_output(work_dir)
    check_disk(work_dir)

    name = (
        f"{number:03d}"
        f"_batch{settings['batch']}"
        f"_shuffle{settings['shuffle']}"
        f"_executor{settings['executor']}"
        f"_driver{settings['driver']}"
    )

    log_file = log_dir / f"{name}.log"

    print(f"\n{'=' * 60}", flush=True)
    print(f"Running: {name}", flush=True)
    print(f"{'=' * 60}", flush=True)

    env = os.environ.copy()

    env.update(
        {
            "DAT535_OUTPUT_DIR": str(work_dir),
            "DAT535_SPARK_MASTER": master,
            "DAT535_FULL_REFRESH": "1",
            "DAT535_VERIFY_CHECKSUMS": "0",
            "DAT535_KEEP_RUNS": "0",
            "DAT535_YEARS": "",
            "PYTHONUNBUFFERED": "1",
        }
    )

    for key, value in settings.items():
        env[ENV_KEYS[key]] = str(value)

    start = time.perf_counter()

    with log_file.open("w") as file:
        process = subprocess.run(
            [
                sys.executable,
                str(ROOT / "run_pipeline.py"),
                "silver",
            ],
            check=False,
            cwd=ROOT,
            env=env,
            stdout=file,
            stderr=subprocess.STDOUT,
        )

    elapsed = time.perf_counter() - start

    result = {
        "number": number,
        **settings,
        "status": "failed",
        "wall_seconds": round(elapsed, 2),
        "log_file": log_file.name,
    }

    ready_file = work_dir / "silver" / "_READY.json"
    run_log = work_dir / "logs" / "last_run.json"

    if run_log.is_file():
        shutil.copy2(
            run_log,
            log_dir / f"{name}_run.json",
        )

    if process.returncode != 0:
        result["error"] = f"Exit code {process.returncode}"

        print(f"FAILED: {log_file}", flush=True)
        return result

    if not ready_file.is_file() or not run_log.is_file():
        result["error"] = "Missing readiness file or run log"
        return result

    try:
        ready = read_json(ready_file)

        report = read_json(work_dir / "silver" / "runs" / ready["run_id"] / "quality_report.json")

        pipeline_log = read_json(run_log)
        stage = pipeline_log["stages"]["silver"]
        actual_settings = pipeline_log["settings"]

        write_json(
            log_dir / f"{name}_quality.json",
            report,
        )

        expected_settings = {
            "batch_months": settings["batch"],
            "spark.sql.shuffle.partitions": str(settings["shuffle"]),
            "spark.executor.memory": settings["executor"],
            "spark.driver.memory": settings["driver"],
            "spark.master": master,
            "full_refresh": True,
        }

        for key, value in expected_settings.items():
            if actual_settings.get(key) != value:
                raise RuntimeError(
                    f"Unexpected setting {key}: {actual_settings.get(key)} != {value}"
                )

        if ready["status"] != "READY":
            raise RuntimeError("Silver run is not ready")

        if stage["status"] != "success":
            raise RuntimeError("Silver stage failed")

        if stage["up_to_date"]:
            raise RuntimeError("Silver unexpectedly reused old output")

        if stage["run_id"] != ready["run_id"]:
            raise RuntimeError("Silver run ID mismatch")

        if report["quality_gate"]["status"] != "PASS":
            raise RuntimeError("Quality gate failed")

        if len(report["processed_periods"]) != 12:
            raise RuntimeError("Expected 12 processed months")

        if report["reused_periods"]:
            raise RuntimeError("Unexpected reused months")

        if len(report["partitions"]) != 12:
            raise RuntimeError("Expected 12 output months")

        result.update(
            {
                "status": "success",
                "silver_seconds": round(stage["elapsed_time"], 2),
                "accepted": report["accepted_records"],
                "rejected": report["rejected_records"],
                "duplicates": report["duplicates_removed"],
                "missing_origin_weather": report["missing_origin_weather"],
                "missing_destination_weather": (report["missing_destination_weather"]),
                "step_seconds": report["step_seconds"],
                "quality_signature": quality_signature(report),
                "months": len(report["partitions"]),
                "run_id": ready["run_id"],
            }
        )

    except (KeyError, OSError, ValueError, RuntimeError) as error:
        result["error"] = str(error)

        print(f"FAILED: {error}", flush=True)
        return result

    print(
        f"SUCCESS: {result['silver_seconds']:.2f}s ({result['accepted']:,} accepted records)",
        flush=True,
    )

    return result


def fastest(candidates):
    valid = [result for result in candidates if result["status"] == "success"]

    if not valid:
        raise RuntimeError("No successful configurations")

    return min(
        valid,
        key=lambda result: result["silver_seconds"],
    )


def configuration(result):
    return {key: result[key] for key in DEFAULTS}


def main():
    parser = argparse.ArgumentParser(description="Benchmark DAT535 Spark configurations.")

    parser.add_argument(
        "--source",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--output",
        required=True,
        type=Path,
    )

    parser.add_argument(
        "--master",
        required=True,
    )

    parser.add_argument(
        "--mode",
        choices=["baseline", "sequential", "grid"],
        default="sequential",
    )

    parser.add_argument(
        "--repeat",
        type=int,
        default=2,
    )

    args = parser.parse_args()

    source = args.source.resolve()
    output = args.output.resolve()

    if args.repeat < 0:
        raise ValueError("--repeat cannot be negative")

    if output == source or output.is_relative_to(source) or source.is_relative_to(output):
        raise RuntimeError("Source and benchmark output must be separate")

    if output.exists():
        raise RuntimeError(f"Output already exists: {output}. Use a new benchmark directory.")

    check_source(source)

    output.mkdir(parents=True)

    stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")

    log_dir = output / "logs" / "performance" / f"config_{stamp}"

    log_dir.mkdir(parents=True)

    check_disk(output)

    print("Copying Dev Bronze into benchmark directory...", flush=True)

    shutil.copytree(
        source / "bronze",
        output / "bronze",
    )

    print(f"Source: {source}", flush=True)
    print(f"Output: {output}", flush=True)
    print(f"Logs: {log_dir}", flush=True)
    print(f"Mode: {args.mode}", flush=True)

    write_json(
        log_dir / "benchmark_settings.json",
        {
            "source": str(source),
            "output": str(output),
            "master": args.master,
            "mode": args.mode,
            "repeat": args.repeat,
            "defaults": DEFAULTS,
            "options": OPTIONS,
            "created_utc": datetime.now(UTC).isoformat(),
        },
    )

    results = []
    tested = {}
    baseline = None

    def run(settings, repeat=False):
        nonlocal baseline

        key = tuple(settings[name] for name in DEFAULTS)

        if not repeat and key in tested:
            return tested[key]

        result = benchmark(
            settings,
            output,
            log_dir,
            args.master,
            len(results) + 1,
        )

        if result["status"] == "success":
            signature = result["quality_signature"]

            if baseline is None:
                baseline = signature

            elif signature != baseline:
                result["status"] = "inconsistent"

                differences = [name for name in baseline if baseline[name] != signature[name]]

                result["error"] = "Quality results differ from baseline: " + ", ".join(differences)

                print(result["error"], flush=True)

        results.append(result)
        tested[key] = result

        save_results(results, log_dir)

        return result

    initial = run(DEFAULTS.copy())

    if initial["status"] != "success":
        raise RuntimeError("Baseline failed. Inspect the benchmark logs.")

    if args.mode == "baseline":
        print("\nBaseline completed successfully.")
        print(f"Results saved to: {log_dir}")
        return

    if args.mode == "grid":
        for values in itertools.product(*OPTIONS.values()):
            run(dict(zip(OPTIONS, values, strict=True)))

    else:
        best = DEFAULTS.copy()

        for parameter, values in OPTIONS.items():
            if len(values) == 1:
                continue

            candidates = [run({**best, parameter: value}) for value in values]

            winner = fastest(candidates)
            best = configuration(winner)

            print(
                f"\nBest after {parameter}: {best} ({winner['silver_seconds']:.2f}s)",
                flush=True,
            )

    ranked = sorted(
        (result for result in results if result["status"] == "success"),
        key=lambda result: result["silver_seconds"],
    )

    finalists = [configuration(result) for result in ranked[:3]]

    if DEFAULTS not in finalists:
        finalists.append(DEFAULTS.copy())

    print("\nFinalist configurations:", flush=True)

    for settings in finalists:
        print(settings, flush=True)

        for _ in range(args.repeat):
            run(settings, repeat=True)

    summary = []

    for settings in finalists:
        matching = [result for result in results if configuration(result) == settings]

        times = [result["silver_seconds"] for result in matching if result["status"] == "success"]

        if not times or len(times) != len(matching):
            continue

        summary.append(
            {
                **settings,
                "median_seconds": round(median(times), 2),
                "min_seconds": min(times),
                "max_seconds": max(times),
                "runs": len(times),
                "status": "success",
            }
        )

    baseline_summary = next(
        (result for result in summary if configuration(result) == DEFAULTS),
        None,
    )

    if baseline_summary:
        baseline_time = baseline_summary["median_seconds"]

        for result in summary:
            result["improvement_pct"] = round(
                100 * (baseline_time - result["median_seconds"]) / baseline_time,
                2,
            )

    summary.sort(key=lambda result: result["median_seconds"])

    write_json(
        log_dir / "configuration_summary.json",
        summary,
    )

    print(f"\n{'=' * 60}")
    print("FINAL BENCHMARK RESULTS")
    print(f"{'=' * 60}")

    for rank, result in enumerate(summary, start=1):
        print(
            f"{rank}. "
            f"batch={result['batch']}, "
            f"shuffle={result['shuffle']}, "
            f"executor={result['executor']}, "
            f"driver={result['driver']} | "
            f"median={result['median_seconds']:.2f}s | "
            f"runs={result['runs']} | "
            f"improvement={result.get('improvement_pct', 'N/A')}%"
        )

    if summary:
        winner = summary[0]

        print("\nBest observed configuration:")

        for key, env_key in ENV_KEYS.items():
            print(f"{env_key}={winner[key]}")

    print(f"\nResults saved to: {log_dir}")


if __name__ == "__main__":
    main()
