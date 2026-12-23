# Operations runbook

## Daily execution and backfill

Activate the environment with `source .venv/bin/activate`.

```sh
retail generate --start 2026-02-01 --end 2026-02-03
retail load --start 2026-02-01 --end 2026-02-03
retail build
retail report
```

Date ranges are inclusive; generated files are under data/source/YYYY-MM-DD.
Use `load`, not `demo`, when replaying manually corrected source files: `demo`
regenerates the source and would erase your local edits. Avoid simultaneously
running Airflow and host commands against the same local warehouse. Local CLI
writers take a filesystem lock. Snowflake runs require a single orchestrated
writer; standard Snowflake table constraints do not enforce key uniqueness.

## Failure recovery

```sh
retail generate --start 2026-02-04 --end 2026-02-04
retail load --start 2026-02-04 --end 2026-02-04 --fail-after-orders
# Previous command intentionally exits nonzero. No partial batch remains.
retail load --start 2026-02-04 --end 2026-02-04
retail build
retail report
```

Successful batch audit rows are in raw.load_audit. The accepted counts mean
validated distinct incoming rows, not counts of newly inserted rows. Every
successful retry adds a separate audit entry. Failure attempts emit JSON to
stderr and do not commit an audit row; preserve CLI/Airflow logs for those.
Quarantine details are stored as JSON in the successful load audit row.
Financial reconciliation runs inside the load transaction; over-refunds, unpaid
non-cancelled orders, and collected payments on cancellations roll back the batch.
After each successful load (even an identical replay), run `retail build` before
`retail report`. A source revision in raw.build_state gates CLI exports. A failed
build removes this marker, so partial marts cannot be exported by the CLI.
Existing exported files remain historical snapshots; the guard does not revoke
files already downloaded or block direct SQL access to the marts. There
is no automatic paging integration; Airflow task failure is visible in its UI.

- Schema mismatch: compare headers to COLUMNS in pipeline.py; deliberately evolve
  the contract or fix the extract, then rerun.
- Invalid records: query quarantine_json, fix source values, rerun affected dates.
- Financial conflict: do not mutate immutable payment IDs. Investigate source
  integrity and use a new refund/adjustment record where appropriate.
- dbt failure: raw can be current while marts are stale or partially rebuilt.
  Inspect dbt/target/run_results.json and dbt/logs/dbt.log, fix the source or SQL,
  rerun load if needed, then build and report. There is no atomic multi-mart
  publication in this learning project; add versioned schemas and a publish step
  before exposing this design to concurrent production consumers.

## Airflow

Start Docker Desktop, then run:

```sh
docker compose up --build -d
docker compose logs airflow
```

Open http://localhost:8080. Airflow standalone prints authentication instructions
and generated credentials in its logs/state directory; no credentials are
hardcoded in this repository. Enable retail_daily. The tasks use the logical
UTC date, run sequentially, and retry twice. catchup is disabled to avoid an
unexpected historical load when enabling the DAG. Enable the DAG before requesting a backfill; paused DAGs leave backfill runs queued.
An enabled daily DAG may also execute its latest scheduled date in the isolated
warehouse. Explicit backfill:

```sh
docker compose exec airflow airflow dags unpause retail_daily --yes
docker compose exec airflow airflow backfill create --dag-id retail_daily --from-date 2026-01-05T06:00:00+00:00 --to-date 2026-01-07T06:00:00+00:00 --max-active-runs 1
```

Inspect progress with `docker compose exec airflow airflow dags list-runs retail_daily --output json`.
After all historical runs succeed, pause the demo with
`docker compose exec airflow airflow dags pause retail_daily --yes`.

This Compose setup is a single-user learning environment, using standalone's
local metadata setup, not a production Airflow deployment. Stop with
`docker compose down`. `docker compose down --volumes` also removes Airflow
metadata/logs but does not remove the mounted project data directory.

## Snowflake with unattended key-pair authentication

For key-free interactive trial runs, see the browser-authentication section below.

Install `pip install '.[dev,snowflake]'`. An administrator must review and run
scripts/snowflake_bootstrap.sql, grant the role to your user, and configure a
key pair. Export the SNOWFLAKE_* variables shown in .env.example. Keep private
keys outside the repository. The sample uses a local unencrypted private key;
protect it with OS file permissions and use your organization's approved
credential mechanism for real deployments. No secret is requested in chat.

```sh
retail generate --start 2026-01-01 --end 2026-01-31
retail load --target snowflake --start 2026-01-01 --end 2026-01-31
retail build --target snowflake
retail report --target snowflake
```

The Snowflake loader PUTs sanitized CSVs to a temporary stage, COPYs into
session temporary tables, then MERGEs all raw tables and the audit record in
one explicit transaction. DDL runs before BEGIN because Snowflake DDL commits
transactions. The browser-OAuth path has passed a complete live trial run,
including all models and tests. Unattended key-pair execution from Airflow has
not been run; configure and validate it separately for your own deployment.

To use Snowflake from Airflow, add SNOWFLAKE_* environment variables, a read-only
key-file bind mount, and DBT_TARGET=snowflake to Compose. The image includes the
Snowflake adapter. Keep max_active_runs=1 and do not run independent writers.

Warehouse auto-suspend is 60 seconds, not a spending cap. Track usage in the
Snowflake UI; suspend RETAIL_WH after the exercise. Drop only this project's
resources when finished and after exporting evidence:

```sql
alter warehouse RETAIL_WH suspend;
-- Optional destructive cleanup, only for this dedicated learning account:
-- drop database RETAIL_DEV;
-- drop warehouse RETAIL_WH;
-- drop role RETAIL_ENGINEER;
```

## Container verification

The official Airflow image builds successfully. The scheduler, triggerer,
dag processor and metadata database were healthy, and the retail DAG executed
all four tasks successfully inside Docker. Compose uses data/airflow.duckdb and
artifacts/airflow so scheduled runs do not modify the separate local demo warehouse.

If the Docker app cannot launch from a sandboxed process, start Docker Desktop
normally from macOS. An earlier sandbox launch error was mistaken for a broken
installation; launching outside the sandbox resolved it without reinstalling.

## Run the DAG without Docker

Use a separate Python 3.12 virtual environment for Airflow so its dependencies
are isolated from dbt. The included requirements-airflow.lock pins the tested set.

```sh
python3.12 -m venv .airflow-venv
.airflow-venv/bin/pip install -r requirements-airflow.lock
export AIRFLOW_HOME="$PWD/.airflow"
export AIRFLOW__CORE__LOAD_EXAMPLES=false
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export RETAIL_CLI="$PWD/.venv/bin/retail"
export DBT_TARGET=local
export RETAIL_DB_PATH="$PWD/data/airflow_validation.duckdb"
export RETAIL_ARTIFACT_DIR="$PWD/artifacts/airflow"
.airflow-venv/bin/airflow db migrate
.airflow-venv/bin/airflow dags test retail_daily 2026-01-01
```

The DAG test actually executes all four tasks. It does not prove the scheduler
was running continuously. For a local UI/scheduler, run
`.airflow-venv/bin/airflow standalone` with those variables; then enable the DAG.

## Interactive Snowflake browser authentication

The local CLI also supports Snowflake's built-in local-application OAuth flow.
Use this on your own laptop for a trial run; key-pair authentication remains the
option for unattended orchestration. Run the project resource setup first. In
a dedicated personal trial, SYSADMIN can own the warehouse/database/schemas;
a shared account should use the scoped RETAIL_ENGINEER role from the bootstrap.

```sh
export SNOWFLAKE_ACCOUNT=your-organization-your-account
export SNOWFLAKE_USER=your-snowflake-username
export SNOWFLAKE_AUTHENTICATOR=OAUTH_AUTHORIZATION_CODE
export SNOWFLAKE_ROLE=SYSADMIN
export SNOWFLAKE_DATABASE=RETAIL_DEV
export SNOWFLAKE_WAREHOUSE=RETAIL_WH
export SNOWFLAKE_DBT_THREADS=1
retail demo --target snowflake --start 2026-01-01 --end 2026-01-31
```

Use the user name returned by `SELECT CURRENT_USER()` for OAuth. A separate
login-name/email alias can authenticate in the browser but fail the driver's
user-to-token binding check. Sign in with the same identity in every browser
prompt. The SDK performs token exchange and certificate verification; this
project does not store passwords or refresh tokens and disables the temporary
credential cache for browser-authenticated connections.

All raw batches, build metadata checks and KPI export share one SDK session in
a CLI invocation. dbt opens its own SDK connections and may request additional
browser sign-ins. Optional SNOWFLAKE_AUTH_REQUEST_DIR replaces automatic browser
launches with private, short-lived authorization-URL files for a user/UI controller.
The SDK callback removes each file when sign-in succeeds or fails. Leave that
variable unset for an ordinary terminal run. Do not commit account-specific
settings or the auth request directory; data/ is ignored by Git.

Reference: https://docs.snowflake.com/en/user-guide/oauth-local-applications
