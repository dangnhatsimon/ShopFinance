"""
Raw Data Loader for Jaffle Shop CDC Pipeline (DuckDB).

Simulates two sequential warehouse ingestion runs:
  - Batch 1: Initial load of cdc_orders, cdc_payments (without `gateway`), and customers.
  - Batch 2: Appends new cdc_orders, evolves schema (`gateway`) + appends new cdc_payments,
             and full-replaces customers (daily full export).

Usage:
    python scripts/load_raw.py --batch 1
    python scripts/load_raw.py --batch 2
"""

from __future__ import annotations

import argparse
import csv
from pathlib import Path

import duckdb

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB_PATH = REPO_ROOT / "warehouse" / "jaffle_shop.duckdb"
DATA_DIR = REPO_ROOT / "data"


def read_csv_header(csv_path: Path) -> list[str]:
    with csv_path.open(newline="", encoding="utf-8") as f:
        return next(csv.reader(f))


def get_existing_columns(con: duckdb.DuckDBPyConnection, schema: str, table: str) -> list[str]:
    rows = con.execute(
        """
        select column_name
        from information_schema.columns
        where table_schema = ? and table_name = ?
        order by ordinal_position
        """,
        [schema, table],
    ).fetchall()
    return [r[0] for r in rows]


def load_cdc_table(
    con: duckdb.DuckDBPyConnection,
    table: str,
    csv_path: Path,
    mode: str,
) -> tuple[int, int]:
    """
    Loads a CDC CSV into raw.<table> as VARCHAR columns (ELT best practice:
    preserve raw landing fidelity, handle typing/casting in dbt staging).
    On append, automatically evolves schema by adding any new columns.
    """
    full_name = f"raw.{table}"
    csv_str = str(csv_path.resolve()).replace("\\", "/")

    if mode == "replace":
        con.execute(
            f"""
            create or replace table {full_name} as
            select *
            from read_csv('{csv_str}', header=true, all_varchar=true, nullstr='')
            """
        )
        added_rows = con.execute(f"select count(*) from {full_name}").fetchone()[0]
        return added_rows, added_rows

    if mode == "append":
        existing_cols = get_existing_columns(con, "raw", table)
        if not existing_cols:
            raise RuntimeError(
                f"Cannot append to {full_name}: table does not exist. Load batch 1 first."
            )

        incoming_cols = read_csv_header(csv_path)
        new_cols = [c for c in incoming_cols if c not in existing_cols]
        for col in new_cols:
            print(f"  [schema evolution] Adding column '{col}' to {full_name}")
            con.execute(f'alter table {full_name} add column "{col}" varchar')

        before_count = con.execute(f"select count(*) from {full_name}").fetchone()[0]
        col_list = ", ".join(f'"{c}"' for c in incoming_cols)
        con.execute(
            f"""
            insert into {full_name} ({col_list})
            select {col_list}
            from read_csv('{csv_str}', header=true, all_varchar=true, nullstr='')
            """
        )
        after_count = con.execute(f"select count(*) from {full_name}").fetchone()[0]
        return after_count - before_count, after_count

    raise ValueError(f"Unsupported mode: {mode}")


def load_batch(batch: int, db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    batch_dir = DATA_DIR / f"batch_{batch}"
    if not batch_dir.exists():
        raise FileNotFoundError(f"Batch directory not found: {batch_dir}")

    con = duckdb.connect(str(db_path))
    try:
        con.execute("create schema if not exists raw")

        if batch == 1:
            print(f"Loading Batch 1 into {db_path} ...")
            o_add, o_tot = load_cdc_table(con, "cdc_orders", batch_dir / "cdc_orders.csv", "replace")
            p_add, p_tot = load_cdc_table(con, "cdc_payments", batch_dir / "cdc_payments.csv", "replace")
            c_add, c_tot = load_cdc_table(con, "customers", batch_dir / "customers.csv", "replace")
        elif batch == 2:
            print(f"Loading Batch 2 into {db_path} ...")
            o_add, o_tot = load_cdc_table(con, "cdc_orders", batch_dir / "cdc_orders.csv", "append")
            p_add, p_tot = load_cdc_table(con, "cdc_payments", batch_dir / "cdc_payments.csv", "append")
            # Customers is a daily full export: each batch replaces the previous one.
            c_add, c_tot = load_cdc_table(con, "customers", batch_dir / "customers.csv", "replace")
        else:
            raise ValueError(f"Unsupported batch number: {batch}. Expected 1 or 2.")

        print(f"  raw.cdc_orders:   +{o_add:,} rows (total: {o_tot:,})")
        print(f"  raw.cdc_payments: +{p_add:,} rows (total: {p_tot:,})")
        print(f"  raw.customers:    replaced ({c_tot:,} rows)")
    finally:
        con.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Load raw Jaffle Shop CSV batches into DuckDB.")
    parser.add_argument("--batch", type=int, required=True, choices=[1, 2], help="Batch number (1 or 2)")
    parser.add_argument(
        "--db-path",
        type=Path,
        default=DEFAULT_DB_PATH,
        help="Path to DuckDB database file (default: warehouse/jaffle_shop.duckdb)",
    )
    args = parser.parse_args()
    load_batch(args.batch, args.db_path)


if __name__ == "__main__":
    main()
