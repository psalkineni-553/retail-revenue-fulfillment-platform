import argparse
from contextlib import nullcontext
from pathlib import Path
from .pipeline import ROOT, days, generate_day, ingest, build, report, local_lock
from .snowflake_auth import snowflake_session


def main():
    parser = argparse.ArgumentParser(description='Retail revenue and fulfillment ELT')
    sub = parser.add_subparsers(dest='command', required=True)
    for command in ['demo', 'generate', 'load', 'build', 'report']:
        p = sub.add_parser(command)
        p.add_argument('--target', choices=['local', 'snowflake'], default='local')
        if command in ['demo', 'generate', 'load']:
            p.add_argument('--start', required=True, help='Inclusive YYYY-MM-DD')
            p.add_argument('--end', required=True, help='Inclusive YYYY-MM-DD')
            p.add_argument('--source-dir', type=Path, default=ROOT / 'data/source')
        if command in ['demo', 'generate']:
            p.add_argument('--orders-per-day', type=int, default=100)
        if command == 'load':
            p.add_argument('--fail-after-orders', action='store_true')
    args = parser.parse_args()
    # Validate the complete date range before mutating files or loading rows.
    batch_days = list(days(args.start, args.end)) if hasattr(args, 'start') else []
    context = local_lock() if args.target == 'local' else (
        nullcontext() if args.command == 'generate' else snowflake_session())
    with context:
        if args.command in ['demo', 'generate']:
            for day in batch_days:
                generate_day(day, args.source_dir, args.orders_per_day)
        if args.command in ['demo', 'load']:
            for day in batch_days:
                ingest(args.source_dir / day.isoformat(), args.target,
                       getattr(args, 'fail_after_orders', False))
        if args.command in ['demo', 'build']:
            build(args.target)
        if args.command in ['demo', 'report']:
            report(args.target)


if __name__ == '__main__':
    main()
