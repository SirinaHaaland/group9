# DAT535 - US flight delays

Group 9. A PySpark data engineering project using the Medallion Architecture to analyse US flight delays, cancellations and observed weather conditions.

## Data sources

| Source | Data |
|---|---|
| [BTS On-Time Performance](https://transtats.bts.gov/PREZIP/) | Monthly domestic flight records |
| [Iowa Environmental Mesonet (IEM)](https://mesonet.agron.iastate.edu/request/download.phtml) | Historical airport weather observations |
| [OpenFlights](https://github.com/jpatokal/openflights) | Airport identifiers, coordinates and time zones (ODbL, pinned source revision) |

Source files are downloaded by the pipeline and stored locally. They are not included in Git.

## Setup

Requirements: Python 3.11+, Java 8, 11 or 17, and sufficient disk space for the source files and processed data. PySpark 3.5.0 is installed through `requirements.txt`.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run the pipeline

Run these commands from the repository root:

```bash
# Download and process one year
DAT535_YEARS=2025 python run_pipeline.py all

# Download and process the production data period
DAT535_YEARS=2023,2024,2025,2026 python run_pipeline.py all
```

Individual stages can also be run in order:

```bash
python run_pipeline.py bronze
python run_pipeline.py silver
python run_pipeline.py gold
```

Without `DAT535_YEARS`, Bronze uses existing local source files.
A failed stage stops the pipeline before the following stages are executed.

Unchanged data is reused automatically. To rebuild Silver and Gold from Bronze:

```bash
DAT535_FULL_REFRESH=1 python run_pipeline.py all
```

## Configuration

The default execution mode is local Spark. Settings can be overridden through environment variables.

| Variable | Default | Purpose |
|---|---|---|
| `DAT535_YEARS` | Unset | Years to download and ingest. `auto` checks the previous and current year |
| `DAT535_PARTIAL_YEARS` | Automatically determined | Years allowed to be incomplete due to source publication delays |
| `DAT535_RAW_DIR` | `data/raw/` | Source files |
| `DAT535_OUTPUT_DIR` | `data/` | Bronze, Silver and Gold outputs |
| `DAT535_SPARK_MASTER` | `local[*]` | Local or standalone Spark master |
| `DAT535_DRIVER_MEMORY` | `2g` | Driver memory |
| `DAT535_EXECUTOR_MEMORY` | `1g` | Executor memory (`2g` on the VM) |
| `DAT535_SHUFFLE_PARTITIONS` | `16` | Shuffle partitions |
| `DAT535_BATCH_MONTHS` | `6` | Months per Silver processing batch |
| `DAT535_KEEP_RUNS` | `3` | Run retention, with published and required runs protected |
| `DAT535_FULL_REFRESH` | Off | Rebuild Silver and Gold |
| `DAT535_VERIFY_CHECKSUMS` | Off | Recalculate raw file checksums |

Quality limits and reference corrections are stored in `config/`.

## Project structure

```text
run_pipeline.py       Pipeline entry point
src/
  bronze/             Download, ingestion and source versioning
  silver/             Cleaning, validation and enrichment
  gold/               Aggregation and validation
  common/             Configuration and publication utilities
config/               Quality limits and reference data
tools/                Scripts for data profiling, quality limits and Spark benchmarking
tests/                Automated tests
notebooks/            Results and validation notebook
evidence/             Saved experiment and quality evidence
data/                 Local source and processed data (ignored by Git)
logs/                 Local execution logs and measurements (ignored by Git)
.github/workflows/    Dev, Production and Scheduled workflows
```

Bronze preserves source columns and ingestion metadata. Silver produces validated
flight-level data enriched with airport information and weather observations.
Gold provides seven analytical datasets:

- `airline_performance`
- `airport_performance`
- `weekday_hour_performance`
- `daily_trends`
- `reported_reasons`
- `weather_at_origin`
- `weather_origin_destination`

Silver and Gold are published as versioned runs. Their `_READY.json` files identify the current published runs.

## Notebook

[`notebooks/results.ipynb`](notebooks/results.ipynb) contains the latest executed results from the production environment,
including data quality checks and performance measurements. Saved outputs can be viewed
without running Spark. To reproduce them, run the pipeline first and then:

```bash
jupyter lab
```

Open `notebooks/results.ipynb` and run all cells. Alternatively, execute a copy from the repository root:

```bash
mkdir -p logs/notebooks
jupyter nbconvert --to notebook --execute \
  --ExecutePreprocessor.timeout=900 \
  --output-dir "$PWD/logs/notebooks" notebooks/results.ipynb
```

Use the same `DAT535_OUTPUT_DIR` and Spark settings as the pipeline when using a non-default environment.

## Tests and performance tools

```bash
python -m pytest -q
ruff check .
ruff format --check .

# Run after the relevant data layers have been built
python tools/profile_thresholds.py
python tools/derive_limits.py
python tools/explain_plans.py
# Show available configuration benchmark options
python tools/benchmark_config.py --help
```

Local logs and measurements are stored under `logs/`. With an explicit output
directory, they are stored under that directory's `logs/` folder.

The `evidence/` directory contains saved threshold profiles, query measurements,
configuration benchmarks, the original quality baseline and evidence of a failed run.

## GitHub Actions

| Workflow | Trigger | Environment |
|---|---|---|
| Dev | Push to `dev` or manual | 2025 data |
| Production | Push to `main` or manual | 2023-2026 data |
| Scheduled (`Pipeline`) | Monthly or manual | Production, previous and current year checked for new data |

The workflows run on the self-hosted VM runner. Dev and Production have separate
output directories and share the raw data. Scheduled execution runs on the first
of each month at 00:00 UTC. Previously ingested years remain available.

Dev and Production run automated tests on pushes. Production also supports optional
profiling and benchmarks. Production and Scheduled runs can provide executed notebooks
and pipeline evidence through GitHub Actions artifacts.

## Final results

Production data covers January 2023 to September 2026 (45 months).

| Measure | Result |
|---|---:|
| Source flight records | 26,227,577 |
| Accepted flight records | 26,227,574 |
| Rejected flight records | 3 |
| Source weather records | 12,507,540 |
| Gold datasets | 7 |
| Automated tests passed | 178 |

All seven Gold datasets reconcile with Silver. The final production notebook and
measurements are included in the repository. Detailed findings and engineering
decisions are covered in the project report.

## Limitations

Historical batch processing only. Weather associations do not establish causality.
Existing raw files are not automatically downloaded again to detect upstream revisions.
Weather revisions affecting neighbouring months may require a full refresh. The
pipeline was tested locally and on a single-machine standalone Spark cluster.