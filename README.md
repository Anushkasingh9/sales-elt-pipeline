# B2B Sales & Revenue ELT Pipeline

An end-to-end, lightweight Data Engineering project built to simulate real-world messy CRM, call-log, and billing data—transforming it into a tested Star Schema with SCD Type 2 history, dead-letter quarantine, and a BI dashboard.

## Stack (8 GB RAM Friendly, 100% Free)
- **Raw Data Lake (Bronze):** Local CSV, JSONL, and Parquet files
- **Warehouse / SQL Engine:** DuckDB
- **Transformation & Data Modeling:** dbt Core (`dbt-duckdb`) *(coming next)*
- **Orchestration & CI:** Prefect + GitHub Actions *(coming next)*
- **Dashboard:** Streamlit + Plotly *(coming next)*

## Quick Start (Day 1)

```powershell
# 1. Create & activate virtual environment
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# 2. Install dependencies
pip install -r requirements.txt

# 3. Generate initial messy historical dataset (CSV + JSONL + Parquet)
python src/generate_data.py --mode initial

# 4. Run an incremental daily drop (simulates new records + updates + bugs)
python src/generate_data.py --mode incremental --run-date 2026-12-29

# 5. Inspect raw files & data quality issues using DuckDB SQL
python src/inspect_raw.py

# 6. Load raw batches idempotently into Bronze DuckDB warehouse
python src/ingest.py --batch all

# 7. Run it again to verify idempotency (all SKIPPED_DUPLICATE, 0 extra rows)
python src/ingest.py --batch all

# 8. Inspect Bronze row counts, dead-letter quarantine & run ledger
python src/inspect_bronze.py

# 9. Run automated tests
pytest -v

# 10. Build Silver + Gold Star Schema + SCD Type 2 Snapshots with dbt Core
cd dbt_sales
dbt seed --profiles-dir .
dbt run --profiles-dir .
dbt snapshot --profiles-dir .
dbt test --profiles-dir .
cd ..

# 11. Inspect Gold Star Schema, top sales reps & revenue reconciliation
python src/inspect_gold.py

# 12. Run the entire ELT pipeline in one command (with retries & backfill)
python -m src.pipeline --start-date 2026-12-30 --end-date 2026-12-30
```

## Day 1–5 Deliverables
- **Day 1:** Reproducible generator (`src/generate_data.py`) producing 3 real-world formats (`accounts.csv`, `sales_reps.csv`, `invoices.csv`, `deals.parquet`, `calls.jsonl`) with deliberately injected bugs, plus DuckDB raw audit (`src/inspect_raw.py`).
- **Day 2:** Idempotent Bronze loader (`src/ingest.py`) with SHA-256 file hashing, atomic DuckDB transactions, schema contract validation, audit columns (`_batch_id`, `_source_file`, `_file_sha256`, `_ingested_at`), dead-letter quarantine (`bronze.quarantine_records`), ingestion ledger (`bronze.ingestion_runs`), and `pytest` verification (`tests/test_ingest.py`).
- **Day 3:** dbt Core Silver layer (`dbt_sales/`) with `fx_rates` seed, reusable DuckDB macros (`generate_schema_name`, `title_case`), 5 deduplicated staging views (`QUALIFY ROW_NUMBER()`), messy currency parsing normalized to USD, safe multi-format timestamp parsing to UTC, and 26 automated dbt data tests.
- **Day 4:** Gold Star Schema (`dim_date`, `dim_accounts`, `dim_sales_reps`, `fct_deals`, `fct_calls`, `fct_invoices`, `mart_rep_performance`), SCD Type 2 snapshots (`snap_deals_history`, `snap_sales_reps_history`), explicit `is_orphan_deal` flagging, and custom SQL reconciliation tests (`assert_won_revenue_reconciles`, `assert_non_negative_deal_amount`).
- **Day 5:** Single-command ELT orchestrator (`src/pipeline.py`) with exponential-backoff retries, structured logging, date-range backfill CLI, `pytest` unit tests (`tests/test_pipeline.py`), `Dockerfile`, and GitHub Actions CI/CD workflow (`.github/workflows/ci.yml`).

## Progress
- [x] **Day 1:** Project setup, messy multi-format sales data generator, DuckDB raw data audit
- [x] **Day 2:** Idempotent Bronze ingestion + schema validation + dead-letter quarantine table + `pytest`
- [x] **Day 3:** dbt Core Silver staging models (cleaning, deduplication, currency normalization, dbt tests)
- [x] **Day 4:** Gold Star Schema (`fct_*`, `dim_*`, `mart_rep_performance`) + SCD Type 2 snapshots + reconciliation tests
- [x] **Day 5:** End-to-end orchestration (`src/pipeline.py`) + backfill CLI + GitHub Actions CI + `Dockerfile`
- [ ] **Day 6:** Streamlit dashboard + architecture diagram + GitHub push + resume bullets
