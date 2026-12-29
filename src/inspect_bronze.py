"""Inspect the Bronze DuckDB warehouse: table counts, run ledger, and dead-letter quarantine."""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

DB_PATH = Path(__file__).resolve().parent.parent / "data" / "warehouse" / "sales_dw.duckdb"


def main() -> None:
    if not DB_PATH.exists():
        raise FileNotFoundError("Warehouse not found. Run: python src/ingest.py --batch all")

    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        print("\n=== BRONZE TABLE ROW COUNTS BY BATCH ===")
        rows = con.execute(
            """
            SELECT 'accounts'   AS tbl, _batch_id, COUNT(*) FROM bronze.accounts   GROUP BY 2
            UNION ALL
            SELECT 'sales_reps', _batch_id, COUNT(*) FROM bronze.sales_reps GROUP BY 2
            UNION ALL
            SELECT 'deals',      _batch_id, COUNT(*) FROM bronze.deals      GROUP BY 2
            UNION ALL
            SELECT 'calls',      _batch_id, COUNT(*) FROM bronze.calls      GROUP BY 2
            UNION ALL
            SELECT 'invoices',   _batch_id, COUNT(*) FROM bronze.invoices   GROUP BY 2
            ORDER BY tbl, _batch_id
            """
        ).fetchall()
        print(f"  {'table':<12} {'batch_id':<24} {'rows':>8}")
        for tbl, batch_id, count in rows:
            print(f"  {tbl:<12} {batch_id:<24} {count:>8}")

        print("\n=== QUARANTINE (DEAD-LETTER) SUMMARY ===")
        q_rows = con.execute(
            """
            SELECT source_table, SPLIT_PART(rejection_reason, ':', 1) AS reason_type, COUNT(*)
            FROM bronze.quarantine_records
            GROUP BY 1, 2
            ORDER BY 1, 3 DESC
            """
        ).fetchall()
        if not q_rows:
            print("  (empty)")
        else:
            print(f"  {'source_table':<14} {'reason_type':<28} {'count':>6}")
            for tbl, reason, count in q_rows:
                print(f"  {tbl:<14} {reason:<28} {count:>6}")

        print("\n=== SAMPLE QUARANTINED ROWS ===")
        samples = con.execute(
            """
            SELECT batch_id, source_table, rejection_reason, raw_payload
            FROM bronze.quarantine_records
            LIMIT 5
            """
        ).fetchall()
        for batch_id, tbl, reason, payload in samples:
            snippet = payload[:95] + "..." if len(payload) > 95 else payload
            print(f"  [{batch_id}] {tbl} | {reason} | {snippet}")

        print("\n=== RECENT INGESTION RUN LEDGER ===")
        runs = con.execute(
            """
            SELECT batch_id, table_name, rows_read, rows_loaded, rows_quarantined, status
            FROM bronze.ingestion_runs
            ORDER BY ingested_at DESC, table_name
            LIMIT 12
            """
        ).fetchall()
        print(f"  {'batch_id':<24} {'table':<12} {'read':>6} {'loaded':>8} {'quar':>6}  status")
        for batch_id, tbl, read, loaded, quar, status in runs:
            print(f"  {batch_id:<24} {tbl:<12} {read:>6} {loaded:>8} {quar:>6}  {status}")
        print()
    finally:
        con.close()


if __name__ == "__main__":
    main()
