"""
End-to-End Pipeline Runner for Jaffle Shop Finance dbt Project.

Executes the exact two-batch sequence required by REQUIREMENTS.md:
  1. Reset warehouse and load Batch 1
  2. Run `dbt build` on Batch 1 -> save output + summary to `outputs/batch_1_build.txt`
  3. Load Batch 2 (append CDC + schema evolution + replace customers)
  4. Run incremental `dbt build` on Batch 2 -> save output + summary to `outputs/batch_2_build.txt`
  5. Prove exact incremental == full-refresh parity -> save to `outputs/incremental_parity_check.txt`

Usage:
    python scripts/run_pipeline.py
"""

from __future__ import annotations

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb

from load_raw import load_batch

REPO_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = REPO_ROOT / "warehouse" / "jaffle_shop.duckdb"
OUTPUTS_DIR = REPO_ROOT / "outputs"

ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def find_dbt_executable() -> str:
    venv_dbt = Path(sys.executable).parent / ("dbt.exe" if os.name == "nt" else "dbt")
    if venv_dbt.exists():
        return str(venv_dbt)
    found = shutil.which("dbt")
    if found:
        return found
    raise FileNotFoundError("Could not locate `dbt` executable.")


def run_dbt_build(db_path: Path) -> str:
    dbt_bin = find_dbt_executable()
    env = os.environ.copy()
    env["DBT_DUCKDB_PATH"] = str(db_path)
    env["NO_COLOR"] = "1"
    proc = subprocess.run(
        [dbt_bin, "build", "--profiles-dir", "."],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    output = strip_ansi(proc.stdout + ("\n" + proc.stderr if proc.stderr else ""))
    if proc.returncode != 0:
        print(output)
        raise RuntimeError(f"dbt build failed with exit code {proc.returncode}")
    return output


def format_table(headers: list[str], rows: list[tuple]) -> str:
    str_rows = [[str(v) if v is not None else "NULL" for v in r] for r in rows]
    widths = [len(h) for h in headers]
    for r in str_rows:
        for i, v in enumerate(r):
            widths[i] = max(widths[i], len(v))
    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    header_line = "| " + " | ".join(h.ljust(widths[i]) for i, h in enumerate(headers)) + " |"
    lines = [sep, header_line, sep]
    for r in str_rows:
        lines.append("| " + " | ".join(v.ljust(widths[i]) for i, v in enumerate(r)) + " |")
    lines.append(sep)
    return "\n".join(lines)


def build_warehouse_summary(db_path: Path, batch: int) -> str:
    con = duckdb.connect(str(db_path), read_only=True)
    parts: list[str] = [f"\n================ WAREHOUSE SUMMARY AFTER BATCH {batch} ================\n"]
    try:
        # 1. Row counts across layers
        tables = [
            "raw.cdc_orders",
            "raw.cdc_payments",
            "raw.customers",
            "intermediate.int_orders_current",
            "intermediate.int_payments_current",
            "pii.snp_customers",
            "pii.dim_customers_pii",
            "marts.dim_customers",
            "marts.dim_customers_history",
            "marts.fct_orders",
            "marts.fct_payments",
            "marts.fct_daily_revenue",
        ]
        count_rows = []
        for t in tables:
            cnt = con.execute(f"select count(*) from {t}").fetchone()[0]
            count_rows.append((t, f"{cnt:,}"))
        parts.append("--- Table Row Counts ---")
        parts.append(format_table(["table", "row_count"], count_rows))

        # 2. Schema of int_payments_current (shows gateway schema evolution)
        p_cols = con.execute(
            """
            select column_name, data_type
            from information_schema.columns
            where table_schema = 'intermediate' and table_name = 'int_payments_current'
            order by ordinal_position
            """
        ).fetchall()
        parts.append("\n--- intermediate.int_payments_current Columns ---")
        parts.append(format_table(["column_name", "data_type"], p_cols))

        # 3. Deleted orders & SCD2 stats
        del_cnt = con.execute(
            "select count(*) from intermediate.int_orders_current where is_deleted"
        ).fetchone()[0]
        hist_changed = con.execute(
            "select count(distinct customer_id) from marts.dim_customers_history where not is_current"
        ).fetchone()[0]
        parts.append(
            f"\nTombstoned soft-deleted orders in int_orders_current: {del_cnt}"
            f"\nCustomers with historical SCD2 versions in dim_customers_history: {hist_changed}"
        )

        # 4. Daily revenue (Apr 10 - Apr 16)
        rev_rows = con.execute(
            """
            select order_date, payment_method, order_count, payment_count, amount
            from marts.fct_daily_revenue
            where order_date between date '2018-04-10' and date '2018-04-16'
            order by order_date, payment_method
            """
        ).fetchall()
        parts.append("\n--- marts.fct_daily_revenue (2018-04-10 to 2018-04-16) ---")
        parts.append(
            format_table(["order_date", "payment_method", "order_count", "payment_count", "amount"], rev_rows)
        )

        # 5. Reconciliation diffs vs finance_daily_revenue.csv
        diff_rows = con.execute(
            """
            select
                order_date,
                payment_method,
                warehouse_order_count,
                finance_order_count,
                order_count_diff,
                warehouse_amount,
                finance_amount,
                amount_diff
            from dbt_test__audit.assert_daily_revenue_matches_finance
            order by order_date, payment_method
            """
        ).fetchall()
        parts.append(f"\n--- Reconciliation Diffs vs finance_daily_revenue.csv ({len(diff_rows)} differing rows) ---")
        if diff_rows:
            parts.append(
                format_table(
                    ["order_date", "payment_method", "wh_orders", "fin_orders", "order_diff", "wh_amount", "fin_amount", "amt_diff"],
                    diff_rows,
                )
            )
        else:
            parts.append("0 differing rows.")
    finally:
        con.close()
    return "\n".join(parts) + "\n"


def main() -> None:
    OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
    if DB_PATH.exists():
        DB_PATH.unlink()
    wal = DB_PATH.with_suffix(".duckdb.wal")
    if wal.exists():
        wal.unlink()

    # --- BATCH 1 ---
    print("=== [1/3] BATCH 1: Load raw data + dbt build ===")
    load_batch(1, DB_PATH)
    b1_out = run_dbt_build(DB_PATH)
    b1_summary = build_warehouse_summary(DB_PATH, 1)
    (OUTPUTS_DIR / "batch_1_build.txt").write_text(b1_out + b1_summary, encoding="utf-8")
    print(b1_out)
    print(b1_summary)

    # --- BATCH 2 ---
    print("=== [2/3] BATCH 2: Load raw data (append + schema evolution) + incremental dbt build ===")
    load_batch(2, DB_PATH)
    b2_out = run_dbt_build(DB_PATH)
    b2_summary = build_warehouse_summary(DB_PATH, 2)
    (OUTPUTS_DIR / "batch_2_build.txt").write_text(b2_out + b2_summary, encoding="utf-8")
    print(b2_out)
    print(b2_summary)

    # --- PARITY CHECK ---
    print("=== [3/3] PARITY CHECK: Incremental vs Full-Refresh ===")
    parity_proc = subprocess.run(
        [sys.executable, str(REPO_ROOT / "scripts" / "verify_incremental_parity.py"), "--db-path", str(DB_PATH)],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
    )
    parity_out = parity_proc.stdout + ("\n" + parity_proc.stderr if parity_proc.stderr else "")
    (OUTPUTS_DIR / "incremental_parity_check.txt").write_text(parity_out, encoding="utf-8")
    print(parity_out)
    if parity_proc.returncode != 0:
        sys.exit(parity_proc.returncode)


if __name__ == "__main__":
    main()
