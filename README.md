# Retail revenue and fulfillment platform

Source: https://github.com/psalkineni-553/retail-revenue-fulfillment-platform

A portfolio Data Engineering / Analytics Engineering project that reconciles
orders, split payments and partial refunds into trustworthy order, customer,
and daily reporting models. It also measures cancellation and delivery delays.

**Data is deterministic synthetic retail history, not real customer or sales
data.** The default demo generates 3,100 orders across January 2026. It runs
without a cloud account. A Snowflake bulk loader/profile and Airflow DAG are
included and verified. The live Snowflake run produced the same metrics as the
local demo, with all six models and 20 checks passing.

## Architecture

```mermaid
flowchart LR
    A[Daily source CSVs<br/>orders · payments · refunds] --> B[Python contract validation<br/>deduplication · quarantine]
    B --> C[Temporary staging tables]
    C --> D[Transactional keyed MERGE<br/>raw tables + load audit]
    D --> E[dbt staging views]
    E --> F[Order fact · Customer dimension<br/>Daily revenue mart]
    F --> G[Reconciliation + quality tests]
    G --> H[JSON KPIs + daily CSV export]
    W[DuckDB local / Snowflake cloud] -. storage .-> D
    O[Airflow daily UTC orchestration] -. extract → load → dbt → report .-> B
```

## Run locally

Use Python 3.12 (supported project range: 3.11–3.13).

```sh
python3.12 -m venv .venv
source .venv/bin/activate
pip install '.[dev]'
retail demo --start 2026-01-01 --end 2026-01-31
pytest -q
```

Or use uv: `uv venv --python 3.12`, then
`uv pip install '.[dev]'` and activate the environment. Pinned transitive
versions from the validated environment are in requirements.lock; for an exact
local dependency set, install `pip install -r requirements.lock` followed by
`pip install --no-deps .`.

The CLI creates:

- `data/source/YYYY-MM-DD/*.csv`: daily source extracts.
- `data/retail.duckdb`: raw and analytics schemas.
- `artifacts/local_summary.json`: summary business metrics.
- `artifacts/local_daily_revenue.csv`: one row per order-date cohort.
- `dbt/target/run_results.json`: dbt model and test results.

After editing Python source, reinstall with `pip install --no-deps .` (or use
`pip install -e .` for editable development). The installed package locates a
checkout-local virtualenv automatically; set RETAIL_PROJECT_DIR for other layouts.

Rerun the same command: raw row counts and financial totals remain unchanged.
Audit entries record each successful load attempt. `--orders-per-day 1000`
generates a larger dataset; use a fresh RETAIL_DB_PATH and source directory for
an isolated benchmark rather than changing an existing feed's identity set.

## What the project demonstrates

- Explicit source contracts, row-level quarantine, fail-fast schema handling.
- Incremental raw upserts, version-aware order corrections and stale replay protection.
- Immutable keyed financial events; duplicates do not inflate receipts.
- Atomic multi-table raw loads with a deliberate failure-injection option.
- Pre-commit reconciliation rejects over-refunds, unpaid orders, and paid cancellations.
- KPI exports require a successful dbt build against the current load revision.
- dbt lineage, reusable staging views, dimensional reporting and 20 quality tests.
- 19 Python tests, including a hand-calculated split-payment/multiple-refund example.
- Airflow dependencies, retries, schedules and explicit backfill instructions.
- Live-verified Snowflake PUT → COPY INTO → transactional MERGE, browser OAuth,
  tagged queries and a zero-copy transient-table clone. Key-pair setup is also supplied.
- CI workflow, runbook, business definitions and interview exercises.

## Reproduce a larger workload

```sh
python scripts/validate.py
python scripts/benchmark.py --orders-per-day 1000
```

The benchmark generates 31,000 synthetic orders in a temporary warehouse,
measures each stage, replays all batches, and checks raw counts and amounts.
It writes `artifacts/benchmark.json`. Timings include process startup and depend
on the machine and other workloads; they are not a production throughput claim.

## Business definitions

**Net receipts = collected payments − refunds**, in integer USD cents. This is
not accounting revenue or profit. Refunds restate the original order-date
cohort. The late-delivery denominator includes delivered orders only.
Payments and refunds are aggregated separately before joins to prevent fanout.
See [the business contract](docs/business-contract.md) for grain, source change
semantics and intentionally excluded accounting concepts.

## Operate and learn

- [Operations runbook](docs/runbook.md): individual stages, backfills, failures,
  Airflow, Snowflake setup, costs and cleanup.
- [Learning checkpoints](docs/learning-guide.md): changes and troubleshooting to
  perform yourself before listing the skills on your resume.
- [Validation evidence](docs/validation.md): actual commands and observed results.
- [Live Snowflake result](docs/evidence/snowflake-validation.json): sanitized metrics and cloud verification.
- [Copy-ready master profile entry](docs/master-profile-entry.txt): project description and verified scope.
- [Snowflake bootstrap](scripts/snowflake_bootstrap.sql): reviewed administrator
  setup; the default local command creates no cloud resources.

## Scope and limitations

This is an ELT learning system, not a production deployment. Marts rebuild fully;
only raw ingestion is incremental. There is no CDC-delete contract, managed
connector/Fivetran integration, SCD2 customer master, certified dbt Semantic
Layer endpoint, or BI dashboard. Definitions and SQL metrics are provided, not
an implementation of the dbt Semantic Layer product. No real source API is used.

The local database uses a filesystem writer lock; Snowflake requires one
orchestrated writer. Data-quality checks run after model creation; publication
of multiple marts is not atomic. Consumer isolation, paging alerts, secrets
management integration and large-scale performance benchmarks are next steps.

Snowflake execution requires your own account. Interactive trial execution was
verified using browser OAuth; unattended Snowflake/Airflow authentication has
not been executed. The source is published on GitHub; see the link above.

## Reference documentation

- [dbt adapter setup](https://docs.getdbt.com/docs/local/connect-data-platform/duckdb-setup)
- [dbt Snowflake setup](https://docs.getdbt.com/docs/local/connect-data-platform/snowflake-setup)
- [Airflow 3.1.3 Docker setup](https://airflow.apache.org/docs/apache-airflow/3.1.3/howto/docker-compose/index.html)
