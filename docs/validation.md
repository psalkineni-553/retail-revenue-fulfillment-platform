# Verification evidence

Originally validated on December 8 and expanded/reverified December 22, 2026,
with Python 3.12.16, dbt Core 1.12.8,
dbt-duckdb 1.9.6, DuckDB 1.5.6 and Airflow 3.1.3.

| Check | Observed result |
|---|---|
| Python pytest suite | 16 passing tests, including a real dbt build on a hand-calculated fixture |
| January local demo | 3,100 order facts, 5,704 payment rows, 341 refund rows |
| dbt build | 6 models and 20 data tests, all successful |
| Full-month rerun | Same order count, payment/refund totals and business KPIs |
| Independent reconciliation | Source CSV payment/refund sums match warehouse output |
| Injected failure | All raw table changes roll back; clean retry succeeds |
| Late correction and stale replay | Newer order persists after older file is replayed |
| Financial reconciliation before commit | Over-refunds, paid cancellations and underpayments rejected with full rollback |
| Report freshness and failed builds | Unbuilt/stale or failed-build marts cannot be exported through the CLI |
| Invalid row / schema drift / orphan | Quarantine / fail-fast / transactional rollback verified |
| Airflow actual DAG execution | All four tasks successful for logical dates Jan 1, Jan 2 and Jan 3, 2026 |
| Snowflake dbt parse | Adapter loads and project parses with placeholder connection settings |
| Docker Compose | Image built; standalone service and full Docker DAG execution succeeded |
| Live Snowflake execution | Not performed: account and credentials not configured |
| Airflow scheduler | Container services healthy; scheduled run completed successfully |
| Actual historical backfill | January 5, 6 and 7, 2026 completed successfully through the scheduler |

## January synthetic KPI snapshot

- Collected payments: 70,750,400 cents ($707,504.00).
- Refunds: 2,108,860 cents ($21,088.60).
- Net receipts: 68,641,540 cents ($686,415.40).
- Delivered orders: 2,852; late deliveries: 1,460 (51.19%).
- Cancelled orders: 248 of 3,100 (8%).

These are simulator outputs, not claims of real business impact.

## Reproduce

```sh
source .venv/bin/activate
pytest -q
python scripts/validate.py
retail demo --start 2026-01-01 --end 2026-01-31
docker compose config --quiet
```

The validation script uses a temporary isolated warehouse, independently sums
source CSV amounts, checks the marts and verifies rerun invariance. Temporary
data is removed after the check. See runbook.md for the Airflow command and
required environment variables. Optional RETAIL_DBT_TARGET_DIR isolates dbt
artifacts for multiple test warehouses; RETAIL_ARTIFACT_DIR isolates KPI exports.

The Snowflake parse validates configuration/model parsing only; it does not
validate authentication, SQL execution, COPY/MERGE behavior or grants in a live
account. No Snowflake, Fivetran or production deployment experience is claimed
from these local results.

## Completion pass - December 22, 2026

- Packaged installation and checkout discovery verified by actual CLI commands.
- Re-executed the updated Airflow DAG for logical date January 3, 2026; all four
  tasks succeeded with the new financial checks and report verification guard.
- Generated dbt catalog and documentation under dbt/target.
- CI runs the assertion-based full-month validation script using locked dependencies.
  The first GitHub Actions run passed after publishing the project.
- Snowflake account/user/key environment variables are not configured. Plugin
  discovery found the native Snowflake plugin disabled by an administrator.
- Initial sandboxed Docker launches returned a misleading missing-executable error.
  Launching outside the sandbox succeeded; no reinstall was needed. The official
  Docker image built, and all four DAG tasks completed in Docker for January 4.
  Compose now isolates its warehouse and artifacts from the host CLI demo.

## Larger isolated workload

`python scripts/benchmark.py --orders-per-day 1000` succeeded:

- 31,000 orders, 57,226 payment records and 3,193 refund records.
- Initial raw load: 28.5082 seconds; replay load: 25.2624 seconds.
- dbt build and all 20 checks: 2.0413 seconds.
- Source replay preserved raw counts and amounts exactly.

These are single local observations on macOS/ARM64, include process startup and
were not collected on an idle dedicated machine. They do not establish a
production SLA or demonstrate an optimization speedup. Regenerate measurements
on your own machine; the script writes artifacts/benchmark.json.

## GitHub publication

Repository: https://github.com/psalkineni-553/retail-revenue-fulfillment-platform

First successful CI run:
https://github.com/psalkineni-553/retail-revenue-fulfillment-platform/actions/runs/51236355247

GitHub Actions installed the locked dependencies, passed all 16 Python tests,
and completed the assertion-based full-month reconciliation/replay script.
The GitHub connector could not write to the new repository; standard Git used
the local credential helper successfully. No credentials were added to source.

## Scheduler and backfill execution

The isolated Docker deployment completed a scheduled December 22 run and three
historical backfill runs for January 5, 6 and 7. All runs finished successfully.
The DAG was paused after verification; Airflow remains available on localhost:8080.
The tested Airflow 3.1.3 CLI uses --from-date and --to-date for backfill creation;
the runbook now uses those verified flags.
