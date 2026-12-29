"""Inspect the Gold Star Schema, executive rep leaderboard, and SCD Type 2 snapshots."""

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
        print("\n=== GOLD STAR SCHEMA & SCD2 SNAPSHOT COUNTS ===")
        tables = [
            "dim_date",
            "dim_accounts",
            "dim_sales_reps",
            "fct_deals",
            "fct_calls",
            "fct_invoices",
            "mart_rep_performance",
            "snap_deals_history",
            "snap_sales_reps_history",
        ]
        print(f"  {'table':<28} {'rows':>8}")
        for tbl in tables:
            cnt = con.execute(f"SELECT COUNT(*) FROM gold.{tbl}").fetchone()[0]
            print(f"  gold.{tbl:<23} {cnt:>8}")

        print("\n=== TOP 5 SALES REPS (gold.mart_rep_performance) ===")
        reps = con.execute(
            """
            SELECT rep_name, territory, won_deals, win_rate_pct, won_revenue_usd, quota_attainment_pct
            FROM gold.mart_rep_performance
            ORDER BY won_revenue_usd DESC
            LIMIT 5
            """
        ).fetchall()
        print(f"  {'rep_name':<22} {'territory':<13} {'won':>4} {'win%':>6} {'won_rev_usd':>14} {'quota%':>8}")
        for name, terr, won, winp, rev, quota in reps:
            print(f"  {name:<22} {terr:<13} {won:>4} {winp:>6.1f} {rev:>14,.2f} {quota:>8.1f}")

        print("\n=== REVENUE RECONCILIATION (SILVER vs GOLD) ===")
        silver_sum, gold_sum = con.execute(
            """
            SELECT
                (SELECT ROUND(SUM(amount_usd), 2) FROM silver.stg_deals),
                (SELECT ROUND(SUM(amount_usd), 2) FROM gold.fct_deals)
            """
        ).fetchone()
        print(f"  silver.stg_deals total_usd : ${silver_sum:,.2f}")
        print(f"  gold.fct_deals   total_usd : ${gold_sum:,.2f}")
        print(f"  difference                 : ${abs(silver_sum - gold_sum):,.2f}")

        print("\n=== ORPHAN RECORD VISIBILITY IN GOLD ===")
        orphan_calls = con.execute("SELECT COUNT(*) FROM gold.fct_calls WHERE is_orphan_deal").fetchone()[0]
        orphan_invs = con.execute("SELECT COUNT(*) FROM gold.fct_invoices WHERE is_orphan_deal").fetchone()[0]
        print(f"  gold.fct_calls    (is_orphan_deal = true) : {orphan_calls}")
        print(f"  gold.fct_invoices (is_orphan_deal = true) : {orphan_invs}")

        print("\n=== SCD TYPE 2 SNAPSHOT HISTORY CHECK ===")
        rep_hist = con.execute(
            """
            SELECT rep_id, territory, dbt_valid_from, dbt_valid_to
            FROM gold.snap_sales_reps_history
            WHERE rep_id IN (
                SELECT rep_id FROM gold.snap_sales_reps_history GROUP BY 1 HAVING COUNT(*) > 1
            )
            ORDER BY rep_id, dbt_valid_from
            LIMIT 6
            """
        ).fetchall()
        expired_reps = con.execute(
            "SELECT COUNT(*) FROM gold.snap_sales_reps_history WHERE dbt_valid_to IS NOT NULL"
        ).fetchone()[0]
        expired_deals = con.execute(
            "SELECT COUNT(*) FROM gold.snap_deals_history WHERE dbt_valid_to IS NOT NULL"
        ).fetchone()[0]
        print(f"  Expired SCD2 rows -> deals: {expired_deals} | sales_reps: {expired_reps}")
        if rep_hist:
            for rep_id, terr, vf, vt in rep_hist:
                print(f"  {rep_id} | territory={terr:<13} | valid_from={str(vf)[:19]} | valid_to={str(vt)[:19] if vt else 'CURRENT'}")
        else:
            print("  (Run a new incremental date via src.pipeline to see territory moves tracked!)")
        print()
    finally:
        con.close()


if __name__ == "__main__":
    main()
