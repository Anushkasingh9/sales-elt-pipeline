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
```

## Day 1 Deliverable
- Reproducible generator (`src/generate_data.py`) producing 3 real-world formats:
  - `accounts.csv`, `sales_reps.csv`, `invoices.csv`
  - `deals.parquet`
  - `calls.jsonl`
- Deliberately injected data bugs: duplicates, mixed currencies & formatted strings, negative amounts, null critical fields, orphan foreign keys, and mixed timezone timestamps.
- DuckDB audit script (`src/inspect_raw.py`) quantifying every data quality issue before cleaning.

## Progress
- [x] **Day 1:** Project setup, messy multi-format sales data generator, DuckDB raw data audit
- [ ] **Day 2:** Idempotent Bronze ingestion + schema validation + dead-letter quarantine table
- [ ] **Day 3:** dbt Core Silver staging models (cleaning, deduplication, currency normalization)
- [ ] **Day 4:** Gold Star Schema (`fct_*`, `dim_*`) + SCD Type 2 snapshots
- [ ] **Day 5:** Data quality tests + pipeline orchestration + backfill CLI
- [ ] **Day 6:** Streamlit dashboard + GitHub Actions CI + final README/resume polish
