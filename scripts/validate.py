"""Reproducible full-month verification; run with .venv/bin/python scripts/validate.py."""
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

root = Path(__file__).resolve().parents[1]
cli = str(Path(sys.executable).parent / 'retail')
with tempfile.TemporaryDirectory(prefix='retail-validation-') as tmp:
    env = dict(os.environ, RETAIL_DB_PATH=str(Path(tmp)/'validation.duckdb'),
               RETAIL_ARTIFACT_DIR=str(Path(tmp)/'artifacts'),
               RETAIL_DBT_TARGET_DIR=str(Path(tmp)/'dbt-target'))
    command = [cli, 'demo', '--start', '2026-01-01', '--end', '2026-01-31',
               '--source-dir', str(Path(tmp)/'source')]
    subprocess.run(command, env=env, check=True)
    path = Path(env['RETAIL_ARTIFACT_DIR']) / 'local_summary.json'
    first = json.loads(path.read_text())
    subprocess.run(command, env=env, check=True)
    assert first == json.loads(path.read_text()), 'Rerun changed metrics'
    payment_total = refund_total = 0
    for day in (Path(tmp)/'source').iterdir():
        with (day/'payments.csv').open() as f:
            payment_total += sum(int(r['amount_cents']) for r in csv.DictReader(f))
        with (day/'refunds.csv').open() as f:
            refund_total += sum(int(r['amount_cents']) for r in csv.DictReader(f))
    assert first['collected_cents'] == payment_total
    assert first['refunded_cents'] == refund_total
    assert first['net_receipts_cents'] == payment_total - refund_total
    assert first['orders'] == 3100
    print('VERIFIED: source CSV reconciliation and full-month rerun invariance')
