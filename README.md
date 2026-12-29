# B2B Sales & Revenue ELT Pipeline

[![Live Dashboard](https://img.shields.io/badge/Live%20Dashboard-Streamlit-FF4B4B?style=for-the-badge&logo=streamlit&logoColor=white)](https://sales-elt-pipeline-singh.streamlit.app/)
[![CI](https://github.com/Anushkasingh9/sales-elt-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Anushkasingh9/sales-elt-pipeline/actions/workflows/ci.yml)

**Live Demo:** https://sales-elt-pipeline-singh.streamlit.app/

An end-to-end, production-style Data Engineering project that ingests messy multi-format CRM, call-log, and billing data (`CSV`, `JSONL`, `Parquet`), validates and quarantines corrupt records, transforms data through a **Medallion Architecture (`bronze` → `silver` → `gold`)** with **dbt Core + DuckDB**, tracks historical changes with **SCD Type 2 snapshots**, and serves an interactive **Streamlit + Plotly** executive & data-reliability dashboard.

Designed to run **100% free and fast on an 8 GB RAM laptop** (zero always-on daemons, full GitHub Actions CI/CD, and Docker recipe included).

---

## Architecture

```mermaid
flowchart LR
    subgraph Sources["Raw Multi-Format Sources"]
        A1["accounts.csv"]
        A2["sales_reps.csv"]
        A3["deals.parquet"]
        A4["calls.jsonl"]
        A5["invoices.csv"]
    end

    subgraph Bronze["Bronze Layer (src/ingest.py)"]
        B1["DuckDB bronze.*<br/>SHA-256 idempotency<br/>Audit columns & txns"]
        BQ["bronze.quarantine_records<br/>(Dead-Letter Table)"]
        BL["bronze.ingestion_runs<br/>(Run Audit Ledger)"]
    end

    subgraph Silver["Silver Layer (dbt Views)"]
        S1["stg_* models<br/>QUALIFY dedupe<br/>USD FX norm · UTC parse"]
        FX["seed: fx_rates.csv"]
    end

    subgraph Gold["Gold Layer (dbt Tables & SCD2)"]
        G1["Star Schema<br/>dim_date · dim_accounts · dim_sales_reps<br/>fct_deals · fct_calls · fct_invoices"]
        GM["mart_rep_performance"]
        GS["SCD Type 2 Snapshots<br/>snap_deals_history<br/>snap_sales_reps_history"]
    end

    BI["Streamlit + Plotly<br/>Executive & DQ Dashboard"]
    CI["GitHub Actions CI<br/>pytest · dbt test · backfill"]

    Sources --> B1
    Sources -. "Invalid rows" .-> BQ
    B1 --> BL
    B1 --> S1
    FX --> S1
    S1 --> G1
    S1 --> GS
    G1 --> GM
    GM --> BI
    G1 --> BI
    GS --> BI
    BQ --> BI
    CI -. "Validates every push" .-> B1
```

---

## Verified Benchmarks (Measured Locally)

| Metric | Measured Result |
| :--- | :--- |
| End-to-end pipeline run (backfill + ingest + dbt seed/run/snapshot/test) | **25.48 s** |
| Incremental idempotent ingestion (`10` already-loaded files skipped, `79` new rows loaded) | **0.36 s** |
| Automated unit & idempotency tests (`pytest`) | **8 / 8 passed** (`2.35 s`) |
| Automated dbt data & reconciliation tests (`dbt test`) | **60 PASS · 2 WARN · 0 ERROR** |
| Revenue reconciliation (`silver.stg_deals` vs `gold.fct_deals`) | **\$36,726,423.01 vs \$36,726,423.01 (`$0.00` diff)** |
| Dead-letter quarantine (`bronze.quarantine_records`) | **68 negative-duration calls isolated** |
| Referential integrity warnings surfaced (not silently dropped) | **42 orphan calls · 8 orphan invoices flagged** |
| Live SCD Type 2 history captured (after `2026-12-30` backfill) | **14 deal transitions · 2 rep territory moves** |

---

## Key Engineering Decisions & Trade-offs

1. **Why DuckDB + Python orchestrator instead of local Airflow + Postgres?**
   Runs in <300 MB RAM locally with zero daemon overhead while delivering identical analytical SQL, Medallion modeling, dbt testing, retries, and backfill semantics—and executes cleanly on free GitHub Actions runners.
2. **Why keep messy currency strings (`'₹4,382,248.27'`, `'EUR 35,996'`, `'TBD'`) in Bronze?**
   Bronze preserves raw truth so history can be reprocessed when business rules evolve. Only *structurally broken* rows (malformed JSON, missing primary/foreign keys, negative call durations) are quarantined at the gate; fixable formatting issues are parsed and audited in Silver.
3. **Why pre-aggregate `calls` and `invoices` before joining in `fct_deals`?**
   Directly joining two 1-to-many child tables causes **fan-out double counting**. Separate CTE aggregations + `assert_won_revenue_reconciles.sql` mathematically guarantee exact `$0.00` revenue drift.
4. **Why flag orphan foreign keys instead of dropping them with `INNER JOIN`?**
   Silently dropping 42 calls or 8 invoices hides upstream CRM/billing bugs from business stakeholders. Explicit `is_orphan_deal` flags keep analytics clean while keeping data issues visible.

---

## Project Structure

```text
sales-elt-pipeline/
├── dashboard/app.py                 # Streamlit + Plotly Executive & Data Reliability app
├── dbt_sales/
│   ├── dbt_project.yml & profiles.yml
│   ├── macros/                      # generate_schema_name, title_case (DuckDB 2.0 lambda)
│   ├── seeds/fx_rates.csv           # Reference FX conversion rates
│   ├── models/
│   │   ├── staging/                 # Silver views: stg_* + _sources.yml + _staging.yml
│   │   └── marts/                   # Gold Star Schema: dim_*, fct_*, mart_rep_performance
│   ├── snapshots/                   # SCD Type 2: snap_deals_history, snap_sales_reps_history
│   └── tests/                       # Singular SQL reconciliation & business rule tests
├── src/
│   ├── generate_data.py             # Seeded messy B2B sales generator (initial + incremental)
│   ├── ingest.py                    # Idempotent Bronze loader (SHA-256, txns, DLQ)
│   ├── pipeline.py                  # Single-command orchestrator (retries, logs, backfill CLI)
│   └── inspect_{raw,bronze,silver,gold}.py
├── tests/                           # pytest suite (idempotency, DLQ, contracts, retries)
├── .github/workflows/ci.yml         # Automated CI pipeline on push/PR (+ optional cron)
├── Dockerfile                       # Containerized pipeline blueprint
├── requirements.txt                 # Core pipeline dependencies
└── requirements-dashboard.txt       # Optional BI dashboard dependencies
```

---

## Quick Start

```powershell
# 1. Setup virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# 2. Run the full end-to-end pipeline (generates initial + 2 incremental days + dbt + tests)
python -m src.pipeline --generate-initial --start-date 2026-12-29 --end-date 2026-12-30

# 3. Inspect any layer
python src/inspect_raw.py
python src/inspect_bronze.py
python src/inspect_silver.py
python src/inspect_gold.py

# 4. Run automated tests
pytest -v

# 5. Launch the Streamlit dashboard
pip install -r requirements-dashboard.txt
streamlit run dashboard/app.py
```

---

## Build Log
- [x] **Day 1:** Project setup, multi-format messy sales generator (`CSV`/`JSONL`/`Parquet`), DuckDB audit
- [x] **Day 2:** Idempotent Bronze loader (SHA-256, atomic txns, schema contracts, dead-letter table, `pytest`)
- [x] **Day 3:** dbt Core Silver layer (`fx_rates` seed, DuckDB macros, window dedupe, currency & UTC parsing)
- [x] **Day 4:** Gold Star Schema (`dim_*`, `fct_*`, `mart_rep_performance`), SCD Type 2 snapshots, reconciliation tests
- [x] **Day 5:** Single-command orchestrator (`src/pipeline.py`), retries, backfill CLI, GitHub Actions CI, `Dockerfile`
- [x] **Day 6:** Streamlit + Plotly dashboard, architecture diagram, trade-offs & verified benchmarks
