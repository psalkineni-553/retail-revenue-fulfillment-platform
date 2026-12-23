"""Measure an isolated synthetic workload; never writes the main warehouse."""
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
from time import perf_counter

import duckdb


def main():
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--orders-per-day', type=int, default=1000)
    parser.add_argument('--output', type=Path, default=root / 'artifacts/benchmark.json')
    args = parser.parse_args()
    if args.orders_per_day < 1:
        parser.error('orders-per-day must be positive')
    cli = str(Path(sys.executable).parent / 'retail')
    with tempfile.TemporaryDirectory(prefix='retail-benchmark-') as tmp:
        directory = Path(tmp)
        env = dict(os.environ, RETAIL_DB_PATH=str(directory/'benchmark.duckdb'),
                   RETAIL_ARTIFACT_DIR=str(directory/'exports'),
                   RETAIL_DBT_TARGET_DIR=str(directory/'dbt-target'))
        date_args = ['--start', '2026-01-01', '--end', '2026-01-31',
                     '--source-dir', str(directory/'source')]
        stages = [
            ('generate', ['generate', *date_args, '--orders-per-day', str(args.orders_per_day)]),
            ('initial_load', ['load', *date_args]),
            ('replay_load', ['load', *date_args]),
            ('build_and_test', ['build']),
            ('report', ['report']),
        ]
        timings = {}
        snapshots = []
        for name, command in stages:
            started = perf_counter()
            with (directory/f'{name}.log').open('w') as log:
                result = subprocess.run([cli, *command], env=env, stdout=log,
                                        stderr=subprocess.STDOUT)
            if result.returncode:
                raise RuntimeError(f'{name} failed:\n' + (directory/f'{name}.log').read_text()[-6000:])
            timings[name] = round(perf_counter()-started, 4)
            if name in ('initial_load', 'replay_load'):
                con = duckdb.connect(env['RETAIL_DB_PATH'], read_only=True)
                try:
                    snapshots.append({table: con.execute(
                        f'select count(*), coalesce(sum(cast(amount_cents as bigint)),0) '
                        f'from raw.{table}').fetchone() for table in ['orders', 'payments', 'refunds']})
                finally:
                    con.close()
        assert snapshots[0] == snapshots[1], 'Replay changed raw counts or amounts'
        summary = json.loads((directory/'exports/local_summary.json').read_text())
        assert summary['orders'] == 31 * args.orders_per_day
        output = {
            'dataset': 'deterministic synthetic January 2026 retail history',
            'environment': {'python': platform.python_version(), 'os': platform.system(),
                            'architecture': platform.machine()},
            'versions': {name: importlib.metadata.version(name)
                         for name in ['duckdb', 'dbt-core', 'dbt-duckdb']},
            'raw_rows': {table: counts[0] for table, counts in snapshots[0].items()},
            'seconds': timings,
            'initial_load_orders_per_second': round(summary['orders']/timings['initial_load'], 2),
            'replay_preserved_raw_counts_and_amounts': True,
            'summary': summary,
            'scope': 'Single local measurement including process startup; not a production SLA or optimization comparison.',
        }
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(output, indent=2)+'\n')
        print(json.dumps(output, indent=2))


if __name__ == '__main__':
    main()
