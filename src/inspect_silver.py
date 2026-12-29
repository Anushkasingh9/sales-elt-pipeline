"""Inspect Bronze vs Silver transformation results in DuckDB."""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "warehouse" / "sales_dw.duckdb"


def main() -> None:
    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        print("\n=== BRONZE -> SILVER DEDUPLICATION SUMMARY ===")
        rows = con.execute(
            """
            SELECT 'accounts',   (SELECT COUNT(*) FROM bronze.accounts),   (SELECT COUNT(*) FROM silver.stg_accounts)
            UNION ALL
            SELECT 'sales_reps', (SELECT COUNT(*) FROM bronze.sales_reps), (SELECT COUNT(*) FROM silver.stg_sales_reps)
            UNION ALL
            SELECT 'deals',      (SELECT COUNT(*) FROM bronze.deals),      (SELECT COUNT(*) FROM silver.stg_deals)
            UNION ALL
            SELECT 'calls',      (SELECT COUNT(*) FROM bronze.calls),      (SELECT COUNT(*) FROM silver.stg_calls)
            UNION ALL
            SELECT 'invoices',   (SELECT COUNT(*) FROM bronze.invoices),   (SELECT COUNT(*) FROM silver.stg_invoices)
            """
        ).fetchall()
        print(f"  {'table':<12} {'bronze_rows':>12} {'silver_rows':>12} {'deduped/merged':>16}")
        for tbl, bronze_n, silver_n in rows:
            print(f"  {tbl:<12} {bronze_n:>12} {silver_n:>12} {bronze_n - silver_n:>16}")

        print("\n=== DEAL AMOUNT QUALITY BREAKDOWN ===")
        q_rows = con.execute(
            """
            SELECT amount_quality_status, COUNT(*), ROUND(COALESCE(SUM(amount_usd), 0), 2)
            FROM silver.stg_deals
            GROUP BY 1
            ORDER BY 2 DESC
            """
        ).fetchall()
        print(f"  {'status':<14} {'deals':>8} {'total_amount_usd':>20}")
        for status, count, total_usd in q_rows:
            print(f"  {status:<14} {count:>8} {total_usd:>20,.2f}")

        print("\n=== SAMPLE PARSED MESSY CURRENCY STRINGS ===")
        samples = con.execute(
            """
            SELECT deal_id, currency, amount_raw, amount_usd, amount_quality_status
            FROM silver.stg_deals
            WHERE amount_raw IS NOT NULL
              AND TRY_CAST(amount_raw AS DOUBLE) IS NULL
            LIMIT 6
            """
        ).fetchall()
        for deal_id, curr, raw, usd, status in samples:
            print(f"  {deal_id}  {curr}  raw={raw!r:<18} -> usd={str(usd):<12} ({status})")

        print("\n=== CALL TIMESTAMP PARSING SUMMARY ===")
        ts_rows = con.execute(
            """
            SELECT is_timestamp_invalid, COUNT(*)
            FROM silver.stg_calls
            GROUP BY 1
            ORDER BY 1
            """
        ).fetchall()
        for invalid, count in ts_rows:
            label = "invalid (NULL called_at_utc)" if invalid else "parsed cleanly to UTC"
            print(f"  {label:<32} {count:>6}")
        print()
    finally:
        con.close()


if __name__ == "__main__":
    main()
