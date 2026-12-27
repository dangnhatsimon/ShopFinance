"""
Verifies exact row-for-row and schema-for-schema parity between:
  (A) Incremental build: Batch 1 -> dbt build -> Batch 2 -> dbt build
  (B) Full-refresh build: Batch 1 + Batch 2 -> dbt build --full-refresh (excluding stateful snapshots)

Usage:
    python scripts/verify_incremental_parity.py
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB_PATH = REPO_ROOT / "warehouse" / "jaffle_shop.duckdb"

TABLES_TO_VERIFY = [
    ("intermediate", "int_orders_current"),
    ("intermediate", "int_payments_current"),
    ("marts", "fct_orders"),
    ("marts", "fct_payments"),
    ("marts", "fct_daily_revenue"),
]


def find_dbt_executable() -> str:
    # Prefer dbt in the same virtualenv as the running Python interpreter
    venv_dbt = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if venv_dbt.exists():
        return str(venv_dbt)
    found = shutil.which("dbt")
    if found:
        return found
    raise FileNotFoundError("Could not locate `dbt` executable.")


def get_columns(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> list[tuple[str, str]]:
    return con.execute(
        """
        select column_name, data_type
        from information_schema.columns
        where table_schema = ? and table_name = ?
        order by ordinal_position
        """,
        [schema, table],
    ).fetchall()


def verify_parity(db_path: Path) -> int:
    if not db_path.exists():
        raise FileNotFoundError(f"DuckDB database not found: {db_path}")

    dbt_bin = find_dbt_executable()

    # 1. Snapshot incremental outputs into a temporary schema inside the same DuckDB
    print("Step 1: Snapshotting incremental model outputs into temporary schema `parity_inc` ...")
    con = duckdb.connect(str(db_path))
    try:
        con.execute("drop schema if exists parity_inc cascade")
        con.execute("create schema parity_inc")
        for schema, table in TABLES_TO_VERIFY:
            con.execute(
                f"create table parity_inc.{table} as select * from {schema}.{table}"
            )
    finally:
        con.close()

    # 2. Run full refresh on all models (excluding stateful SCD2 snapshot)
    print("Step 2: Running `dbt build --full-refresh --exclude resource_type:snapshot` ...")
    env = os.environ.copy()
    env["DBT_DUCKDB_PATH"] = str(db_path)
    result = subprocess.run(
        [
            dbt_bin,
            "build",
            "--full-refresh",
            "--exclude",
            "resource_type:snapshot",
            "--profiles-dir",
            ".",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        print(result.stdout)
        print(result.stderr, file=sys.stderr)
        raise RuntimeError(f"Full-refresh dbt build failed with exit code {result.returncode}")

    # 3. Compare schema, row counts, and exact row-level symmetric differences
    print("\nStep 3: Comparing Incremental vs Full-Refresh outputs (exact schema + row parity):")
    all_passed = True
    con = duckdb.connect(str(db_path))
    try:
        for schema, table in TABLES_TO_VERIFY:
            inc_rel = f"parity_inc.{table}"
            full_rel = f"{schema}.{table}"

            inc_cols = get_columns(con, "parity_inc", table)
            full_cols = get_columns(con, schema, table)
            schema_match = inc_cols == full_cols

            inc_cnt = con.execute(f"select count(*) from {inc_rel}").fetchone()[0]
            full_cnt = con.execute(f"select count(*) from {full_rel}").fetchone()[0]

            if schema_match:
                col_list = ", ".join(f'"{c}"' for c, _ in inc_cols)
                only_in_inc = con.execute(
                    f"select count(*) from (select {col_list} from {inc_rel} except select {col_list} from {full_rel})"
                ).fetchone()[0]
                only_in_full = con.execute(
                    f"select count(*) from (select {col_list} from {full_rel} except select {col_list} from {inc_rel})"
                ).fetchone()[0]
            else:
                only_in_inc = -1
                only_in_full = -1

            passed = schema_match and inc_cnt == full_cnt and only_in_inc == 0 and only_in_full == 0
            status = "PASS" if passed else "FAIL"
            label = f"{schema}.{table}"
            print(
                f"  [{status}] {label:<36} | rows: inc={inc_cnt:,} vs full={full_cnt:,} "
                f"| cols_match={schema_match} | diff=(+{only_in_inc}, -{only_in_full})"
            )
            if not passed:
                all_passed = False
                if not schema_match:
                    print(f"         inc_cols : {inc_cols}")
                    print(f"         full_cols: {full_cols}")
    finally:
        con.execute("drop schema if exists parity_inc cascade")
        con.close()

    if all_passed:
        print("\nALL 5 MODELS MATCH 100% (EXACT SCHEMA + ROW-FOR-ROW PARITY).")
        return 0
    else:
        print("\nPARITY CHECK FAILED!", file=sys.stderr)
        return 1


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify incremental vs full-refresh parity.")
    parser.add_argument("--db-path", type=Path, default=DEFAULT_DB_PATH)
    args = parser.parse_args()
    sys.exit(verify_parity(args.db_path))


if __name__ == "__main__":
    main()
