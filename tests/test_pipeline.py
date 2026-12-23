import csv
from datetime import date

import pytest

from retail_platform.pipeline import (
    COLUMNS, clean_batch, connect, generate_day, ingest, write_csv,
)


@pytest.fixture
def batch(tmp_path, monkeypatch):
    monkeypatch.setenv('RETAIL_DB_PATH', str(tmp_path / 'warehouse.duckdb'))
    monkeypatch.setenv('RETAIL_DBT_TARGET_DIR', str(tmp_path / 'dbt-target'))
    return generate_day(date(2026, 1, 1), tmp_path / 'source', 30)


def query(sql):
    con = connect('local')
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def rows(folder, table):
    with (folder / f'{table}.csv').open() as f:
        return list(csv.DictReader(f))


def test_rerun_preserves_counts_and_totals(batch):
    ingest(batch)
    before = query('select count(*), sum(cast(amount_cents as bigint)) from raw.payments')
    ingest(batch)
    assert query('select count(*), sum(cast(amount_cents as bigint)) from raw.payments') == before
    assert query('select count(*) from raw.orders') == [(30,)]
    assert query('select count(*) from raw.load_audit') == [(2,)]


def test_interrupted_load_is_atomic_and_recoverable(batch):
    with pytest.raises(RuntimeError, match='Injected failure'):
        ingest(batch, fail_after_orders=True)
    for table in ['orders', 'payments', 'refunds', 'load_audit']:
        assert query(f'select count(*) from raw.{table}') == [(0,)]
    ingest(batch)
    assert query('select count(*) from raw.orders') == [(30,)]


def test_invalid_row_is_quarantined(batch):
    source = rows(batch, 'orders')
    bad = dict(source[0], order_id='invalid', amount_cents='-100')
    write_csv(batch / 'orders.csv', COLUMNS['orders'], source + [bad])
    result = ingest(batch)
    assert result['quarantined'] == 1
    assert query('select count(*) from raw.orders') == [(30,)]
    audit = query('select quarantine_json from raw.load_audit')[0][0]
    assert 'amount outside supported range' in audit


def test_late_correction_wins_and_stale_replay_does_not_undo_it(batch):
    ingest(batch)
    source = rows(batch, 'orders')
    old = [dict(row) for row in source]
    source[1]['delivered_date'] = '2026-01-10'
    source[1]['updated_at'] = '2026-02-01T01:00:00'
    write_csv(batch / 'orders.csv', COLUMNS['orders'], source)
    ingest(batch)
    write_csv(batch / 'orders.csv', COLUMNS['orders'], old)
    ingest(batch)
    assert query("select delivered_date from raw.orders where order_id='20260101-00001'") == [('2026-01-10',)]


def test_incompatible_schema_fails_before_mutation(batch):
    (batch / 'payments.csv').write_text('unexpected_column\n42\n')
    with pytest.raises(ValueError, match='incompatible CSV schema'):
        clean_batch(batch)


def test_conflicting_duplicate_fails(batch):
    source = rows(batch, 'orders')
    write_csv(batch / 'orders.csv', COLUMNS['orders'], source + [dict(source[0], amount_cents='200')])
    with pytest.raises(ValueError, match='conflicting duplicate'):
        clean_batch(batch)


def test_equal_version_conflict_against_existing_data_fails(batch):
    ingest(batch)
    source = rows(batch, 'orders')
    source[1]['amount_cents'] = '200'
    write_csv(batch / 'orders.csv', COLUMNS['orders'], source)
    with pytest.raises(ValueError, match='same-version order conflict'):
        ingest(batch)
    assert query('select count(*) from raw.load_audit') == [(1,)]


def test_orphan_reference_rolls_back_batch(batch):
    source = rows(batch, 'payments')
    source[0]['order_id'] = 'missing-order'
    write_csv(batch / 'payments.csv', COLUMNS['payments'], source)
    with pytest.raises(ValueError, match='orphan order references'):
        ingest(batch)
    assert query('select count(*) from raw.orders') == [(0,)]


def test_exact_duplicate_collapses(batch):
    source = rows(batch, 'orders')
    write_csv(batch / 'orders.csv', COLUMNS['orders'], source + [source[1]])
    cleaned, rejected = clean_batch(batch)
    assert len(cleaned['orders']) == 30
    assert rejected == []


def test_financial_record_cannot_be_overwritten(batch):
    ingest(batch)
    source = rows(batch, 'payments')
    source[0]['amount_cents'] = '1'
    write_csv(batch / 'payments.csv', COLUMNS['payments'], source)
    with pytest.raises(ValueError, match='immutable financial record conflict'):
        ingest(batch)
    assert query('select count(*) from raw.load_audit') == [(1,)]


def test_dbt_models_match_hand_calculated_split_tender_and_refunds(batch):
    from retail_platform.pipeline import build
    orders = [
        ['a', 'c1', '2026-01-01', 'delivered', '10000', '2026-01-05', '2026-01-04', '2026-01-10T00:00:00'],
        ['b', 'c1', '2026-01-01', 'cancelled', '5000', '2026-01-05', '', '2026-01-10T00:00:00'],
        ['c', 'c2', '2026-01-01', 'delivered', '2000', '2026-01-05', '2026-01-07', '2026-01-10T00:00:00'],
    ]
    payments = [['p1', 'a', '4000'], ['p2', 'a', '6000'], ['p3', 'c', '2000']]
    refunds = [['r1', 'a', '1000'], ['r2', 'a', '500']]
    for table, values in [('orders', orders), ('payments', payments), ('refunds', refunds)]:
        write_csv(batch / f'{table}.csv', COLUMNS[table],
                  [dict(zip(COLUMNS[table], value)) for value in values])
    ingest(batch)
    build()
    assert query('select order_id, net_receipts_cents from analytics.fct_orders order by order_id') == [
        ('a', 8500), ('b', 0), ('c', 2000)]
    assert query('''select orders, cancelled_orders, collected_cents, refunded_cents,
        net_receipts_cents, delivered_orders, late_deliveries from analytics.daily_revenue''') == [
        (3, 1, 12000, 1500, 10500, 2, 1)]


@pytest.mark.parametrize('problem', ['over_refund', 'cancelled_payment', 'underpayment'])
def test_financially_inconsistent_batch_never_commits(batch, problem):
    payments = rows(batch, 'payments')
    refunds = rows(batch, 'refunds')
    if problem == 'over_refund':
        refunds.append({'refund_id': 'too-large', 'order_id': payments[0]['order_id'],
                        'amount_cents': '1000000000000'})
    elif problem == 'cancelled_payment':
        payments.append({'payment_id': 'cancelled-payment', 'order_id': '20260101-00000',
                         'amount_cents': '100'})
    else:
        payments.pop(0)
    write_csv(batch / 'payments.csv', COLUMNS['payments'], payments)
    write_csv(batch / 'refunds.csv', COLUMNS['refunds'], refunds)
    with pytest.raises(ValueError, match='financial reconciliation failed'):
        ingest(batch)
    for table in ['orders', 'payments', 'refunds', 'load_audit']:
        assert query(f'select count(*) from raw.{table}') == [(0,)]


def test_reporting_requires_successful_build_of_current_source(batch, monkeypatch, tmp_path):
    from retail_platform.pipeline import build, report
    monkeypatch.setenv('RETAIL_ARTIFACT_DIR', str(tmp_path / 'exports'))
    ingest(batch)
    with pytest.raises(RuntimeError, match='unverified or stale'):
        report()
    build()
    assert report()['orders'] == 30
    ingest(batch)
    with pytest.raises(RuntimeError, match='unverified or stale'):
        report()


def test_failed_dbt_build_revokes_previous_report_verification(batch, monkeypatch, tmp_path):
    import subprocess
    from retail_platform.pipeline import build, report
    monkeypatch.setenv('RETAIL_ARTIFACT_DIR', str(tmp_path / 'exports'))
    ingest(batch)
    build()
    assert report()['orders'] == 30
    # Deliberately bypass ingestion to exercise dbt's independent defense.
    query("update raw.refunds set amount_cents='1000000000000'")
    with pytest.raises(subprocess.CalledProcessError):
        build()
    with pytest.raises(RuntimeError, match='unverified or stale'):
        report()
