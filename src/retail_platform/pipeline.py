"""Deterministic source simulation and transactional raw ingestion.

Amounts are integer USD cents. Source files are upsert feeds, never delete feeds.
"""
from __future__ import annotations

import csv
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timedelta
from pathlib import Path

def project_root() -> Path:
    configured = os.environ.get('RETAIL_PROJECT_DIR')
    if configured:
        return Path(configured).resolve()
    # Support editable installs, a checkout-local virtualenv, and installed wheels.
    candidates = [Path(__file__).resolve().parents[2], Path(sys.prefix).parent,
                  Path.cwd(), *Path.cwd().parents]
    for candidate in candidates:
        if (candidate / 'dbt/dbt_project.yml').is_file() and (candidate / 'pyproject.toml').is_file():
            return candidate.resolve()
    raise RuntimeError('Set RETAIL_PROJECT_DIR to the retail project checkout')


ROOT = project_root()
COLUMNS = {
    'orders': ['order_id', 'customer_id', 'order_date', 'status', 'amount_cents',
               'promised_date', 'delivered_date', 'updated_at'],
    'payments': ['payment_id', 'order_id', 'amount_cents'],
    'refunds': ['refund_id', 'order_id', 'amount_cents'],
}
KEYS = {'orders': 'order_id', 'payments': 'payment_id', 'refunds': 'refund_id'}
STATUSES = {'placed', 'shipped', 'delivered', 'cancelled'}


def days(start: str, end: str):
    current, stop = date.fromisoformat(start), date.fromisoformat(end)
    if stop < current:
        raise ValueError('end date must be on or after start date')
    while current <= stop:
        yield current
        current += timedelta(days=1)


def write_csv(path: Path, columns: list[str], rows: list[dict]):
    path.parent.mkdir(parents=True, exist_ok=True)
    # Atomic replacement avoids ingestion observing a partially written extract.
    temp = path.with_suffix('.tmp')
    with temp.open('w', newline='') as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    temp.replace(path)


def generate_day(day: date, root: Path, orders_per_day: int = 100) -> Path:
    """Synthetic, reproducible independent daily feed; no customer data."""
    if orders_per_day < 1:
        raise ValueError('orders_per_day must be positive')
    rows = {table: [] for table in COLUMNS}
    for i in range(orders_per_day):
        oid = f'{day:%Y%m%d}-{i:05d}'
        n = int(hashlib.sha256(oid.encode()).hexdigest()[:12], 16)
        amount = 1000 + n % 49001
        cancelled = i % 13 == 0
        promised = day + timedelta(days=5)
        delivery = day + timedelta(days=3 + n % 6)
        rows['orders'].append(dict(zip(COLUMNS['orders'], [
            oid, f'C{n % 400:04d}', day.isoformat(),
            'cancelled' if cancelled else 'delivered', amount,
            promised.isoformat(), '' if cancelled else delivery.isoformat(),
            f'{day}T23:00:00',
        ])))
        if not cancelled:
            # Split tender intentionally exercises one-to-many payment fanout.
            for suffix, cents in [('a', amount // 2), ('b', amount - amount // 2)]:
                rows['payments'].append(dict(zip(COLUMNS['payments'],
                    [f'P-{oid}-{suffix}', oid, cents])))
            if i % 9 == 0:
                rows['refunds'].append(dict(zip(COLUMNS['refunds'],
                    [f'R-{oid}', oid, amount // 4])))
    folder = root / day.isoformat()
    for table, columns in COLUMNS.items():
        write_csv(folder / f'{table}.csv', columns, rows[table])
    return folder


def clean_batch(folder: Path):
    cleaned, rejected = {}, []
    for table, columns in COLUMNS.items():
        with (folder / f'{table}.csv').open(newline='') as f:
            reader = csv.DictReader(f)
            if reader.fieldnames != columns:
                raise ValueError(f'{table}: incompatible CSV schema: {reader.fieldnames}')
            winners = {}
            for number, raw in enumerate(reader, 2):
                row = dict(raw)
                try:
                    if None in row or any(value is None for value in row.values()):
                        raise ValueError('incorrect CSV field count')
                    if any(not row[c].strip() for c in columns if c != 'delivered_date'):
                        raise ValueError('missing required value')
                    amount = int(row['amount_cents'])
                    if not 0 <= amount <= 10**12:
                        raise ValueError('amount outside supported range')
                    row['amount_cents'] = str(amount)
                    if table == 'orders':
                        ordered = date.fromisoformat(row['order_date'])
                        promised = date.fromisoformat(row['promised_date'])
                        if promised < ordered:
                            raise ValueError('promise precedes order')
                        if row['status'] not in STATUSES:
                            raise ValueError('unknown status')
                        updated = datetime.fromisoformat(row['updated_at'])
                        if updated.tzinfo is not None:
                            raise ValueError('updated_at must be timezone-naive UTC')
                        row['updated_at'] = updated.isoformat()
                        if row['delivered_date']:
                            if date.fromisoformat(row['delivered_date']) < ordered:
                                raise ValueError('delivery precedes order')
                        if (row['status'] == 'delivered') != bool(row['delivered_date']):
                            raise ValueError('delivery date inconsistent with status')
                except (ValueError, TypeError) as exc:
                    rejected.append({'table': table, 'line': number,
                                     'reason': str(exc), 'row': raw})
                    continue
                key = row[KEYS[table]]
                old = winners.get(key)
                if old is not None and old != row:
                    if table != 'orders' or old['updated_at'] == row['updated_at']:
                        raise ValueError(f'{table}: conflicting duplicate key {key}')
                    if old['updated_at'] > row['updated_at']:
                        continue
                winners[key] = row
            cleaned[table] = list(winners.values())
    return cleaned, rejected


def database_path() -> Path:
    return Path(os.environ.get('RETAIL_DB_PATH', str(ROOT / 'data/retail.duckdb'))).resolve()


def connect(target: str):
    if target == 'local':
        import duckdb
        path = database_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        return duckdb.connect(str(path))
    if target != 'snowflake':
        raise ValueError('unsupported target')
    import snowflake.connector
    return snowflake.connector.connect(
        account=os.environ['SNOWFLAKE_ACCOUNT'], user=os.environ['SNOWFLAKE_USER'],
        private_key_file=os.environ['SNOWFLAKE_PRIVATE_KEY_PATH'],
        role=os.environ.get('SNOWFLAKE_ROLE', 'RETAIL_ENGINEER'),
        warehouse=os.environ.get('SNOWFLAKE_WAREHOUSE', 'RETAIL_WH'),
        database=os.environ.get('SNOWFLAKE_DATABASE', 'RETAIL_DEV'),
        schema='RAW', paramstyle='qmark',
    )


@contextmanager
def local_lock():
    """Serialize local writers and dbt subprocesses across CLI invocations."""
    import fcntl
    path = database_path().with_suffix('.lock')
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def initialize(cursor, target='local'):
    if target == 'local':
        cursor.execute('create schema if not exists raw')
    for table, columns in COLUMNS.items():
        ddl = ', '.join(f'{c} varchar' for c in columns)
        cursor.execute(f'create table if not exists raw.{table} ({ddl})')
    cursor.execute('''create table if not exists raw.load_audit (
        run_id varchar, batch varchar, loaded_at timestamp,
        counts_json varchar, quarantine_json varchar)''')


def ingest(folder: Path, target='local', fail_after_orders=False):
    records, rejected = clean_batch(folder)
    connection = connect(target)
    cursor = connection.cursor()
    run_id = str(uuid.uuid4())
    try:
        initialize(cursor, target)
        # Prepare temporary tables before BEGIN: Snowflake DDL auto-commits.
        for table, columns in COLUMNS.items():
            cursor.execute(f'create or replace temporary table incoming_{table} '
                           f'as select * from raw.{table} where 1=0')
            if records[table]:
                if target == 'snowflake':
                    # Bulk load sanitized CSV into a session-scoped staging table.
                    # The shared raw tables are only touched after BEGIN below.
                    cursor.execute('create temporary stage if not exists retail_upload')
                    with tempfile.TemporaryDirectory(prefix='retail-') as temp:
                        path = Path(temp) / f'{table}.csv'
                        write_csv(path, columns, records[table])
                        uri = path.resolve().as_uri().replace("'", "''")
                        cursor.execute(f"put '{uri}' @retail_upload auto_compress=false overwrite=true")
                        cursor.execute(f"""copy into incoming_{table}
                            from @retail_upload/{table}.csv
                            file_format=(type=csv skip_header=1
                              field_optionally_enclosed_by='\"'
                              empty_field_as_null=true)
                            on_error='ABORT_STATEMENT'""")
                else:
                    placeholders = ','.join('?' for _ in columns)
                    cursor.executemany(f'insert into incoming_{table} values ({placeholders})',
                                       [[r[c] or None for c in columns] for r in records[table]])
        cursor.execute('begin transaction')
        for table, columns in COLUMNS.items():
            key = KEYS[table]
            # Orders carry source update timestamps, so stale batches cannot undo corrections.
            condition = ''
            if table == 'orders':
                conflict = cursor.execute('''select count(*) from raw.orders t
                    join incoming_orders s on t.order_id=s.order_id
                    where t.updated_at=s.updated_at and (''' + ' or '.join(
                    f"coalesce(t.{c}, '') <> coalesce(s.{c}, '')" for c in columns if c != key
                    ) + ')').fetchone()[0]
                if conflict:
                    raise ValueError('same-version order conflict against warehouse')
                condition = ' and s.updated_at > t.updated_at'
            else:
                differences = ' or '.join(
                    f"coalesce(t.{c}, '') <> coalesce(s.{c}, '')"
                    for c in columns if c != key)
                conflict = cursor.execute(f'''select count(*) from raw.{table} t
                    join incoming_{table} s on t.{key}=s.{key}
                    where {differences}''').fetchone()[0]
                if conflict:
                    raise ValueError(f'{table}: immutable financial record conflict')
            assignments = ', '.join(f'{c}=s.{c}' for c in columns if c != key)
            cursor.execute(f'''merge into raw.{table} t using incoming_{table} s
                on t.{key}=s.{key}
                when matched{condition} then update set {assignments}
                when not matched then insert ({', '.join(columns)})
                values ({', '.join('s.'+c for c in columns)})''')
            if table == 'orders' and fail_after_orders:
                raise RuntimeError('Injected failure after order merge; transaction rolled back')
        for table in ('payments', 'refunds'):
            orphans = cursor.execute(f'''select count(*) from raw.{table} p
                left join raw.orders o on p.order_id=o.order_id
                where o.order_id is null''').fetchone()[0]
            if orphans:
                raise ValueError(f'{table}: orphan order references; batch rolled back')
        # Reject inconsistent financial snapshots before any raw facts commit.
        financial_errors = cursor.execute('''with payments as (
            select order_id, sum(cast(amount_cents as bigint)) as paid
            from raw.payments group by order_id
        ), refunds as (
            select order_id, sum(cast(amount_cents as bigint)) as refunded
            from raw.refunds group by order_id
        )
        select count(*) from raw.orders o
        left join payments p on o.order_id=p.order_id
        left join refunds r on o.order_id=r.order_id
        where coalesce(r.refunded,0) > coalesce(p.paid,0)
           or (o.status='cancelled' and coalesce(p.paid,0) <> 0)
           or (o.status<>'cancelled' and
               coalesce(p.paid,0) <> cast(o.amount_cents as bigint))''').fetchone()[0]
        if financial_errors:
            raise ValueError('financial reconciliation failed; batch rolled back')
        counts = {table: len(rows) for table, rows in records.items()}
        cursor.execute('insert into raw.load_audit values (?, ?, current_timestamp, ?, ?)',
                       [run_id, folder.name, json.dumps(counts), json.dumps(rejected)])
        cursor.execute('commit')
        result = dict(run_id=run_id, batch=folder.name, accepted=counts,
                      quarantined=len(rejected), target=target, status='committed')
        print(json.dumps(result), flush=True)
        return result
    except Exception:
        try:
            cursor.execute('rollback')
        except Exception:
            pass
        print(json.dumps(dict(run_id=run_id, batch=folder.name, status='failed')), file=sys.stderr)
        raise
    finally:
        cursor.close()
        connection.close()


def begin_build(target):
    """Invalidate exports until every dbt model and quality check succeeds."""
    connection = connect(target)
    try:
        cursor = connection.cursor()
        cursor.execute("""create table if not exists raw.build_state (
            source_revision bigint, built_at timestamp)""")
        cursor.execute('delete from raw.build_state')
        return cursor.execute('select count(*) from raw.load_audit').fetchone()[0]
    finally:
        connection.close()


def finish_build(target, revision):
    connection = connect(target)
    try:
        cursor = connection.cursor()
        current = cursor.execute('select count(*) from raw.load_audit').fetchone()[0]
        if current != revision:
            raise RuntimeError('Source changed during dbt build; rerun build before reporting')
        cursor.execute('insert into raw.build_state values (?, current_timestamp)', [revision])
    finally:
        connection.close()


def require_current_build(cursor):
    revision = cursor.execute('select count(*) from raw.load_audit').fetchone()[0]
    exists = cursor.execute("""select count(*) from information_schema.tables
        where lower(table_schema)='raw' and lower(table_name)='build_state'""").fetchone()[0]
    state = cursor.execute('select source_revision from raw.build_state').fetchall() if exists else []
    if len(state) != 1 or state[0][0] != revision:
        raise RuntimeError('Analytics are unverified or stale; run retail build successfully before reporting')


def build(target='local'):
    revision = begin_build(target)
    env = dict(os.environ, DBT_TARGET=target, RETAIL_DB_PATH=str(database_path()))
    executable = Path(sys.executable).parent / 'dbt'
    subprocess.run([str(executable), 'build', '--project-dir', str(ROOT / 'dbt'),
                    '--profiles-dir', str(ROOT / 'dbt'),
                    '--target-path', os.environ.get('RETAIL_DBT_TARGET_DIR', str(ROOT / 'dbt/target'))],
                   env=env, check=True)
    finish_build(target, revision)


def report(target='local'):
    connection = connect(target)
    try:
        cursor = connection.cursor()
        require_current_build(cursor)
        totals = cursor.execute('''select count(*), coalesce(sum(collected_cents),0),
            coalesce(sum(refunded_cents),0), coalesce(sum(net_receipts_cents),0),
            coalesce(sum(late_delivery),0), coalesce(sum(delivered_order),0)
            from analytics.fct_orders''').fetchone()
        values = dict(zip(['orders', 'collected_cents', 'refunded_cents',
                           'net_receipts_cents', 'late_deliveries', 'delivered_orders'], totals))
        values['late_delivery_rate'] = round(totals[4] / totals[5], 4) if totals[5] else None
        output = Path(os.environ.get('RETAIL_ARTIFACT_DIR', ROOT / 'artifacts'))
        output.mkdir(parents=True, exist_ok=True)
        (output / f'{target}_summary.json').write_text(json.dumps(values, indent=2) + '\n')
        rows = cursor.execute('select * from analytics.daily_revenue order by order_date').fetchall()
        with (output / f'{target}_daily_revenue.csv').open('w', newline='') as f:
            writer = csv.writer(f)
            writer.writerow([d[0].lower() for d in cursor.description])
            writer.writerows(rows)
        print(json.dumps(values, indent=2))
        return values
    finally:
        connection.close()
