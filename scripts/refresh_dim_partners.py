#!/usr/bin/env python3
"""Refresh dim_partners with company/contact rollup fields.

This script refreshes only the `partners` dimension from Odoo and writes:
    <DATA_LAKE_ROOT>/star-schema/dim_partners.parquet

It is used by Vendor Performance so PO/vendor metrics assigned to individual
contacts can be consolidated to their parent/commercial company.
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _load_env(repo_root: Path) -> None:
    """Load .env if python-dotenv is available; keep script usable without it."""
    try:
        from dotenv import load_dotenv  # type: ignore
    except Exception:
        return
    load_dotenv(repo_root / ".env")


def _configure_paths(repo_root: Path, data_lake_root: str | None) -> None:
    """Set DATA_LAKE_ROOT before importing ETL modules."""
    if data_lake_root:
        os.environ["DATA_LAKE_ROOT"] = str(Path(data_lake_root).expanduser().resolve())
        return

    # Docker normally provides DATA_LAKE_ROOT=/data-lake. Do not override it.
    if os.environ.get("DATA_LAKE_ROOT"):
        return

    # Some .env files use DATA_LAKE_PATH for docker-compose bind mount.
    # If present, use it for direct host execution.
    data_lake_path = os.environ.get("DATA_LAKE_PATH")
    if data_lake_path:
        p = Path(data_lake_path).expanduser()
        if not p.is_absolute():
            p = repo_root / p
        os.environ["DATA_LAKE_ROOT"] = str(p.resolve())
        return

    # Friendly local default for running from a cloned repo.
    os.environ["DATA_LAKE_ROOT"] = str((repo_root / "data-lake").resolve())


def _print_sample(dim_partners_file: str, sample: str | None) -> None:
    if not sample:
        return

    try:
        import polars as pl
    except Exception as exc:
        print(f"\n[WARN] Cannot print sample because polars import failed: {exc}")
        return

    path = Path(dim_partners_file)
    if not path.exists():
        print(f"\n[WARN] dim_partners file not found: {path}")
        return

    df = pl.read_parquet(path)
    print(f"\nOutput file: {path}")
    print(f"Rows       : {df.height:,}")
    print(f"Columns    : {', '.join(df.columns)}")

    required_cols = [
        "partner_id",
        "partner_name",
        "is_company",
        "parent_partner_id",
        "parent_partner_name",
        "commercial_partner_id",
        "commercial_partner_name",
    ]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        print(f"[WARN] Missing expected columns: {missing}")
    else:
        print("[OK] Company/contact rollup columns are present.")

    needle = sample.lower()
    available_cols = [c for c in required_cols if c in df.columns]
    rows = []
    for rec in df.select(available_cols).iter_rows(named=True):
        haystack = " | ".join(str(rec.get(c) or "") for c in available_cols).lower()
        if needle in haystack:
            rows.append(rec)
        if len(rows) >= 20:
            break

    if not rows:
        print(f"\nNo sample rows matching: {sample!r}")
        return

    print(f"\nSample rows matching {sample!r} (max 20):")
    print(pl.DataFrame(rows))


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Refresh only dim_partners from Odoo, including parent/commercial company fields."
    )
    parser.add_argument(
        "--data-lake-root",
        help="Override DATA_LAKE_ROOT. Example: ./data-lake or /data-lake",
    )
    parser.add_argument(
        "--sample",
        default="Lovani",
        help="Print sample rows containing this text after refresh. Use empty string to disable. Default: Lovani",
    )
    args = parser.parse_args()

    repo_root = _repo_root()
    sys.path.insert(0, str(repo_root))

    _load_env(repo_root)
    _configure_paths(repo_root, args.data_lake_root)

    print("Refreshing dim_partners...")
    print(f"Repo root     : {repo_root}")
    print(f"DATA_LAKE_ROOT: {os.environ.get('DATA_LAKE_ROOT')}")

    # Import after DATA_LAKE_ROOT is configured.
    from etl.config import DIM_PARTNERS_FILE
    from etl.extract.dimensions import refresh_dimensions_incremental

    result = refresh_dimensions_incremental(["partners"])
    print(f"\nRefresh result: {result}")

    sample = args.sample.strip() if args.sample is not None else None
    _print_sample(DIM_PARTNERS_FILE, sample or None)

    print("\nDone. Vendor Performance will use the refreshed company rollup on next query/app reload.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
