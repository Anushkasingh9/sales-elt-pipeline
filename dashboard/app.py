"""Executive Revenue & Data Reliability Dashboard (Streamlit + Plotly + DuckDB).

Reads directly from the Gold Star Schema, Bronze audit tables, and SCD Type 2 snapshots.
"""

from __future__ import annotations

import sys
import threading
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

DB_PATH = PROJECT_ROOT / "data" / "warehouse" / "sales_dw.duckdb"

st.set_page_config(
    page_title="B2B Sales & Revenue ELT Dashboard",
    page_icon="📊",
    layout="wide",
)


@st.cache_resource
def _bootstrap_lock() -> threading.Lock:
    return threading.Lock()


def _warehouse_is_ready() -> bool:
    if not DB_PATH.exists():
        return False
    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        con.execute("SELECT 1 FROM gold.fct_deals LIMIT 1")
        return True
    except duckdb.Error:
        return False
    finally:
        con.close()


def ensure_warehouse_exists() -> None:
    """Auto-build sample warehouse safely once on fresh deploys (thread-safe)."""
    if _warehouse_is_ready():
        return

    with _bootstrap_lock():
        if _warehouse_is_ready():
            return
        from src.pipeline import run_pipeline

        with st.spinner("First run detected — building DuckDB warehouse & dbt models..."):
            run_pipeline(
                generate_initial_flag=True,
                start_date="2026-12-29",
                end_date="2026-12-30",
            )


@st.cache_data(ttl=60)
def query_df(sql: str) -> pd.DataFrame:
    con = duckdb.connect(str(DB_PATH), read_only=True)
    try:
        return con.execute(sql).df()
    finally:
        con.close()


def main() -> None:
    ensure_warehouse_exists()

    st.title("B2B Sales & Revenue ELT Platform")
    st.caption(
        "Powered by **DuckDB + dbt Core + Star Schema + SCD Type 2** · "
        "Zero-daemon, idempotent Medallion pipeline (`bronze` → `silver` → `gold`)"
    )

    tab_exec, tab_reps, tab_dq, tab_scd = st.tabs(
        [
            "Revenue & Pipeline",
            "Sales Rep Leaderboard",
            "Data Quality & Reliability",
            "SCD Type 2 History",
        ]
    )

    # ── TAB 1: EXECUTIVE REVENUE OVERVIEW ─────────────────────────────────────
    with tab_exec:
        deals_df = query_df(
            """
            SELECT
                f.deal_id,
                f.stage,
                f.is_closed,
                f.is_won,
                f.amount_usd,
                f.amount_quality_status,
                f.currency,
                f.billing_gap_usd,
                f.created_at_utc,
                a.region,
                a.segment,
                a.industry,
                dd.year_month
            FROM gold.fct_deals f
            JOIN gold.dim_accounts a ON f.account_sk = a.account_sk
            LEFT JOIN gold.dim_date dd ON f.created_date_key = dd.date_key
            """
        )

        # Sidebar filters scoped cleanly to the business view
        with st.sidebar:
            st.header("Filters")
            regions = ["All"] + sorted(deals_df["region"].dropna().unique().tolist())
            segments = ["All"] + sorted(deals_df["segment"].dropna().unique().tolist())
            sel_region = st.selectbox("Region", regions)
            sel_segment = st.selectbox("Segment", segments)

        filtered = deals_df.copy()
        if sel_region != "All":
            filtered = filtered[filtered["region"] == sel_region]
        if sel_segment != "All":
            filtered = filtered[filtered["segment"] == sel_segment]

        won_rev = filtered.loc[filtered["is_won"], "amount_usd"].sum()
        open_pipe = filtered.loc[~filtered["is_closed"], "amount_usd"].sum()
        won_cnt = int(filtered["is_won"].sum())
        lost_cnt = int((filtered["stage"] == "Closed Lost").sum())
        win_rate = (100.0 * won_cnt / (won_cnt + lost_cnt)) if (won_cnt + lost_cnt) > 0 else 0.0

        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Won Revenue (USD)", f"${won_rev:,.0f}")
        c2.metric("Open Pipeline (USD)", f"${open_pipe:,.0f}")
        c3.metric("Win Rate", f"{win_rate:.1f}%")
        c4.metric("Total Deals", f"{len(filtered):,}")

        col_left, col_right = st.columns(2)
        with col_left:
            stage_order = [
                "Discovery",
                "Qualified",
                "Proposal",
                "Negotiation",
                "Closed Won",
                "Closed Lost",
                "Unknown",
            ]
            stage_df = (
                filtered.groupby("stage", as_index=False)["amount_usd"]
                .sum()
                .rename(columns={"amount_usd": "pipeline_usd"})
            )
            stage_df["stage"] = pd.Categorical(stage_df["stage"], categories=stage_order, ordered=True)
            stage_df = stage_df.sort_values("stage")
            fig_stage = px.bar(
                stage_df,
                x="stage",
                y="pipeline_usd",
                title="Pipeline Value by Deal Stage (USD)",
                text_auto=".2s",
                color="stage",
            )
            fig_stage.update_layout(showlegend=False, yaxis_title="Amount (USD)", xaxis_title="")
            st.plotly_chart(fig_stage, width="stretch")

        with col_right:
            monthly_won = (
                filtered[filtered["is_won"] & filtered["year_month"].notna()]
                .groupby("year_month", as_index=False)["amount_usd"]
                .sum()
                .sort_values("year_month")
            )
            fig_month = px.line(
                monthly_won,
                x="year_month",
                y="amount_usd",
                markers=True,
                title="Monthly Won Revenue Trend (USD)",
            )
            fig_month.update_layout(yaxis_title="Won Revenue (USD)", xaxis_title="Month")
            st.plotly_chart(fig_month, width="stretch")

        col_r, col_s = st.columns(2)
        with col_r:
            reg_df = (
                filtered[filtered["is_won"]]
                .groupby("region", as_index=False)["amount_usd"]
                .sum()
                .sort_values("amount_usd", ascending=False)
            )
            fig_reg = px.bar(
                reg_df,
                x="region",
                y="amount_usd",
                title="Won Revenue by Region",
                text_auto=".2s",
            )
            fig_reg.update_layout(yaxis_title="Won Revenue (USD)", xaxis_title="")
            st.plotly_chart(fig_reg, width="stretch")

        with col_s:
            ind_df = (
                filtered[filtered["is_won"]]
                .groupby("industry", as_index=False)["amount_usd"]
                .sum()
                .sort_values("amount_usd", ascending=True)
            )
            fig_ind = px.bar(
                ind_df,
                x="amount_usd",
                y="industry",
                orientation="h",
                title="Won Revenue by Industry",
                text_auto=".2s",
            )
            fig_ind.update_layout(xaxis_title="Won Revenue (USD)", yaxis_title="")
            st.plotly_chart(fig_ind, width="stretch")

    # ── TAB 2: SALES REP LEADERBOARD ──────────────────────────────────────────
    with tab_reps:
        reps_df = query_df("SELECT * FROM gold.mart_rep_performance ORDER BY won_revenue_usd DESC")
        territories = sorted(reps_df["territory"].unique().tolist())
        sel_terr = st.multiselect("Filter by Territory", territories, default=territories)
        rep_view = reps_df[reps_df["territory"].isin(sel_terr)]

        fig_rep = px.bar(
            rep_view.head(12),
            x="rep_name",
            y="won_revenue_usd",
            color="territory",
            title="Top Sales Reps by Won Revenue (USD)",
            text_auto=".2s",
        )
        fig_rep.update_layout(xaxis_title="", yaxis_title="Won Revenue (USD)")
        st.plotly_chart(fig_rep, width="stretch")

        st.dataframe(
            rep_view[
                [
                    "rep_name",
                    "team",
                    "territory",
                    "won_deals",
                    "open_deals",
                    "win_rate_pct",
                    "won_revenue_usd",
                    "quota_attainment_pct",
                    "total_calls",
                    "avg_call_duration_min",
                ]
            ],
            width="stretch",
            hide_index=True,
        )

    # ── TAB 3: DATA QUALITY & RELIABILITY ─────────────────────────────────────
    with tab_dq:
        st.subheader("Pipeline Health & Reconciliation Checks")

        recon = query_df(
            """
            SELECT
                (SELECT ROUND(SUM(amount_usd), 2) FROM silver.stg_deals) AS silver_usd,
                (SELECT ROUND(SUM(amount_usd), 2) FROM gold.fct_deals) AS gold_usd,
                (SELECT COUNT(*) FROM bronze.quarantine_records) AS quarantined_rows,
                (SELECT COUNT(*) FROM gold.fct_calls WHERE is_orphan_deal) AS orphan_calls,
                (SELECT COUNT(*) FROM gold.fct_invoices WHERE is_orphan_deal) AS orphan_invoices
            """
        ).iloc[0]

        diff = abs(float(recon["silver_usd"]) - float(recon["gold_usd"]))
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Silver vs Gold Diff", f"${diff:,.2f}", delta="Exact Match" if diff < 0.01 else "Mismatch")
        m2.metric("Quarantined Rows", f"{int(recon['quarantined_rows']):,}")
        m3.metric("Orphan Calls Flagged", f"{int(recon['orphan_calls']):,}")
        m4.metric("Orphan Invoices Flagged", f"{int(recon['orphan_invoices']):,}")

        col_q1, col_q2 = st.columns(2)
        with col_q1:
            amt_q = query_df(
                """
                SELECT amount_quality_status, COUNT(*) AS deal_count
                FROM silver.stg_deals
                GROUP BY 1
                ORDER BY 2 DESC
                """
            )
            fig_q = px.pie(
                amt_q,
                names="amount_quality_status",
                values="deal_count",
                title="Deal Amount Quality Breakdown (Silver)",
                hole=0.45,
            )
            st.plotly_chart(fig_q, width="stretch")

        with col_q2:
            quar_df = query_df(
                """
                SELECT source_table, SPLIT_PART(rejection_reason, ':', 1) AS reason_type, COUNT(*) AS rows
                FROM bronze.quarantine_records
                GROUP BY 1, 2
                ORDER BY 3 DESC
                """
            )
            st.markdown("**Dead-Letter Quarantine Breakdown (`bronze.quarantine_records`)**")
            st.dataframe(quar_df, width="stretch", hide_index=True)

        st.markdown("**Recent Ingestion Run Ledger (`bronze.ingestion_runs`)**")
        runs_df = query_df(
            """
            SELECT batch_id, table_name, rows_read, rows_loaded, rows_quarantined, status, ingested_at
            FROM bronze.ingestion_runs
            ORDER BY ingested_at DESC, table_name
            LIMIT 25
            """
        )
        st.dataframe(runs_df, width="stretch", hide_index=True)

    # ── TAB 4: SCD TYPE 2 HISTORY ─────────────────────────────────────────────
    with tab_scd:
        st.subheader("Slowly Changing Dimension (SCD Type 2) History")
        st.write(
            "Whenever a sales rep moves territory or a deal transitions stage across daily runs, "
            "`dbt snapshot` expires the previous row (`dbt_valid_to`) and inserts a new current version."
        )

        rep_hist = query_df(
            """
            SELECT rep_id, rep_name, territory, team, dbt_valid_from, dbt_valid_to
            FROM gold.snap_sales_reps_history
            WHERE rep_id IN (
                SELECT rep_id FROM gold.snap_sales_reps_history GROUP BY 1 HAVING COUNT(*) > 1
            )
            ORDER BY rep_id, dbt_valid_from
            """
        )
        st.markdown("**Sales Rep Territory Changes (`gold.snap_sales_reps_history`)**")
        if rep_hist.empty:
            st.info("Run another incremental day via `python -m src.pipeline --start-date YYYY-MM-DD` to see history versions appear.")
        else:
            st.dataframe(rep_hist, width="stretch", hide_index=True)

        deal_hist = query_df(
            """
            SELECT deal_id, stage, amount_usd, rep_id, dbt_valid_from, dbt_valid_to
            FROM gold.snap_deals_history
            WHERE deal_id IN (
                SELECT deal_id FROM gold.snap_deals_history GROUP BY 1 HAVING COUNT(*) > 1
            )
            ORDER BY deal_id, dbt_valid_from
            LIMIT 40
            """
        )
        st.markdown("**Deal Stage Transitions (`gold.snap_deals_history`)**")
        if deal_hist.empty:
            st.info("No historical deal transitions yet.")
        else:
            st.dataframe(deal_hist, width="stretch", hide_index=True)


if __name__ == "__main__":
    main()
