#!/usr/bin/env python3
"""Build agg_vendor_company_daily for a date range.

Examples:
  python scripts/build_vendor_company_aggregates.py --start 2025-02-01 --end 2025-02-28
  python scripts/build_vendor_company_aggregates.py --start 2025-02-01 --end 2025-02-28 --data-lake-root ./data-lake
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date, timedelta
from pathlib import Path


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _load_env(repo_root: Path) -> None:
    try:
        from dotenv import load_dotenv  # type: ignore
    except Exception:
        return
    load_dotenv(repo_root / '.env')


def _configure_paths(repo_root: Path, data_lake_root: str | None) -> None:
    if data_lake_root:
        os.environ['DATA_LAKE_ROOT'] = str(Path(data_lake_root).expanduser().resolve())
    elif not os.environ.get('DATA_LAKE_ROOT'):
        data_lake_path = os.environ.get('DATA_LAKE_PATH')
        if data_lake_path:
            p = Path(data_lake_path).expanduser()
            if not p.is_absolute():
                p = repo_root / p
            os.environ['DATA_LAKE_ROOT'] = str(p.resolve())
        else:
            os.environ['DATA_LAKE_ROOT'] = str((repo_root / 'data-lake').resolve())


def _iter_dates(start: date, end: date):
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def main() -> int:
    parser = argparse.ArgumentParser(description='Build company-level vendor daily aggregates.')
    parser.add_argument('--start', required=True, help='Start date YYYY-MM-DD')
    parser.add_argument('--end', required=True, help='End date YYYY-MM-DD')
    parser.add_argument('--data-lake-root', help='Override DATA_LAKE_ROOT, e.g. ./data-lake or /data-lake')
    parser.add_argument('--refresh-partners', action='store_true', help='Refresh dim_partners before building aggregates')
    args = parser.parse_args()

    repo_root = _repo_root()
    sys.path.insert(0, str(repo_root))
    _load_env(repo_root)
    _configure_paths(repo_root, args.data_lake_root)

    start = date.fromisoformat(args.start)
    end = date.fromisoformat(args.end)
    if start > end:
        start, end = end, start

    print('Building agg_vendor_company_daily')
    print(f'Repo root     : {repo_root}')
    print(f'DATA_LAKE_ROOT: {os.environ.get("DATA_LAKE_ROOT")}')
    print(f'Range         : {start} -> {end}')

    if args.refresh_partners:
        from etl.extract.dimensions import refresh_dimensions_incremental
        print('\nRefreshing dim_partners first...')
        print(refresh_dimensions_incremental(['partners']))

    # Modular path (Celery removed): build + write the aggregate directly.
    from etl.core.vendor_aggregator import build_vendor_company_daily_aggregate
    from etl.load.star_schema import update_agg_vendor_company_daily

    ok = 0
    failed = 0
    for d in _iter_dates(start, end):
        ds = d.isoformat()
        print(f'\n=== {ds} ===')
        try:
            df = build_vendor_company_daily_aggregate(ds)
            path = update_agg_vendor_company_daily(df, ds)
            if path:
                print(f'OK: {path}')
                ok += 1
            else:
                print('WARN: aggregate task returned None')
                failed += 1
        except Exception as exc:
            print(f'ERROR: {exc}')
            failed += 1

    print(f'\nDone. OK={ok}, failed={failed}')
    return 0 if failed == 0 else 1


if __name__ == '__main__':
    raise SystemExit(main())
