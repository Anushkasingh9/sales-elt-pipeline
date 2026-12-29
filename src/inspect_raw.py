"""Inspect raw Bronze files directly with DuckDB SQL and print a data quality audit.

No warehouse load required yet—DuckDB queries CSV, JSONL, and Parquet in place.
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

RAW_INITIAL = Path(__file__).resolve().parent.parent / "data" / "raw" / "initial"


def main() -> None:
    if not RAW_INITIAL.exists():
        raise FileNotFoundError(
            "No initial raw data found. Run: python src/generate_data.py --mode initial"
        )

    con = duckdb.connect(":memory:")
    accounts = (RAW_INITIAL / "accounts.csv").as_posix()
    reps = (RAW_INITIAL / "sales_reps.csv").as_posix()
    deals = (RAW_INITIAL / "deals.parquet").as_posix()
    calls = (RAW_INITIAL / "calls.jsonl").as_posix()
    invoices = (RAW_INITIAL / "invoices.csv").as_posix()

    print("\n=== RAW FILE ROW COUNTS (DuckDB direct query) ===")
    row_counts = con.execute(
        f"""
        SELECT 'accounts.csv'   AS file_name, COUNT(*) AS total_rows, COUNT(DISTINCT account_id) AS distinct_ids FROM read_csv_auto('{accounts}')
        UNION ALL
        SELECT 'sales_reps.csv', COUNT(*), COUNT(DISTINCT rep_id) FROM read_csv_auto('{reps}')
        UNION ALL
        SELECT 'deals.parquet',  COUNT(*), COUNT(DISTINCT deal_id) FROM read_parquet('{deals}')
        UNION ALL
        SELECT 'calls.jsonl',    COUNT(*), COUNT(DISTINCT call_id) FROM read_json_auto('{calls}')
        UNION ALL
        SELECT 'invoices.csv',   COUNT(*), COUNT(DISTINCT invoice_id) FROM read_csv_auto('{invoices}')
        """
    ).fetchall()

    print(f"  {'file_name':<18} {'total_rows':>12} {'distinct_ids':>14} {'duplicate_ids':>15}")
    for fname, total, distinct in row_counts:
        print(f"  {fname:<18} {total:>12} {distinct:>14} {total - distinct:>15}")

    print("\n=== DATA QUALITY ISSUES DETECTED ===")
    checks = [
        ("deals: null amount_raw", f"SELECT COUNT(*) FROM read_parquet('{deals}') WHERE amount_raw IS NULL"),
        (
            "deals: non-numeric amount_raw (symbols/text)",
            f"SELECT COUNT(*) FROM read_parquet('{deals}') WHERE amount_raw IS NOT NULL AND TRY_CAST(amount_raw AS DOUBLE) IS NULL",
        ),
        (
            "deals: negative amounts",
            f"SELECT COUNT(*) FROM read_parquet('{deals}') WHERE TRY_CAST(amount_raw AS DOUBLE) < 0",
        ),
        ("deals: null stage", f"SELECT COUNT(*) FROM read_parquet('{deals}') WHERE stage IS NULL"),
        (
            "deals: lowercase currency codes",
            f"SELECT COUNT(*) FROM read_parquet('{deals}') WHERE currency <> UPPER(currency)",
        ),
        ("reps: missing emails", f"SELECT COUNT(*) FROM read_csv_auto('{reps}') WHERE email IS NULL"),
        ("accounts: missing industry", f"SELECT COUNT(*) FROM read_csv_auto('{accounts}') WHERE industry IS NULL"),
        (
            "calls: negative duration_sec",
            f"SELECT COUNT(*) FROM read_json_auto('{calls}') WHERE duration_sec < 0",
        ),
        (
            "calls: unparseable timestamps",
            f"SELECT COUNT(*) FROM read_json_auto('{calls}') WHERE TRY_CAST(called_at AS TIMESTAMPTZ) IS NULL",
        ),
        (
            "calls: orphan deal_id (missing in deals)",
            f"""
            SELECT COUNT(*) FROM read_json_auto('{calls}') c
            LEFT JOIN (SELECT DISTINCT deal_id FROM read_parquet('{deals}')) d
              ON c.deal_id = d.deal_id
            WHERE d.deal_id IS NULL
            """,
        ),
        (
            "invoices: negative billed_amount",
            f"SELECT COUNT(*) FROM read_csv_auto('{invoices}') WHERE billed_amount < 0",
        ),
        (
            "invoices: orphan deal_id (missing in deals)",
            f"""
            SELECT COUNT(*) FROM read_csv_auto('{invoices}') i
            LEFT JOIN (SELECT DISTINCT deal_id FROM read_parquet('{deals}')) d
              ON i.deal_id = d.deal_id
            WHERE d.deal_id IS NULL
            """,
        ),
    ]

    for label, query in checks:
        count = con.execute(query).fetchone()[0]
        print(f"  {label:<46} {count:>6}")

    print("\n=== SAMPLE MESSY DEAL AMOUNTS ===")
    samples = con.execute(
        f"""
        SELECT deal_id, stage, currency, amount_raw
        FROM read_parquet('{deals}')
        WHERE amount_raw IS NULL
           OR TRY_CAST(amount_raw AS DOUBLE) IS NULL
           OR TRY_CAST(amount_raw AS DOUBLE) < 0
        LIMIT 8
        """
    ).fetchall()
    for deal_id, stage, curr, amt in samples:
        print(f"  {deal_id}  stage={str(stage):<12}  currency={curr:<4}  amount_raw={amt!r}")
    print()


if __name__ == "__main__":
    main()
