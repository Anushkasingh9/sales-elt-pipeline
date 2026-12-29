"""Generate realistic, intentionally messy B2B sales data across 3 formats.

Outputs:
    accounts.csv     - Customer companies (CRM export)
    sales_reps.csv   - Sales team roster, territories & quotas
    deals.parquet    - Deal pipeline records (raw string amounts, mixed currencies)
    calls.jsonl      - Sales call activity logs (mixed timezone formats)
    invoices.csv     - Billing records (some orphan foreign keys & mismatches)

Modes:
    initial      - Creates a 6-month historical backfill in data/raw/initial/
    incremental  - Creates a daily delta drop in data/raw/incremental_<run_date>/
                   containing new records, deal stage updates, rep territory moves,
                   and late-arriving invoices (great for incremental loads & SCD Type 2).
"""

from __future__ import annotations

import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from faker import Faker

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = PROJECT_ROOT / "data" / "raw"

INDUSTRIES = ["SaaS", "FinTech", "E-Commerce", "Healthcare", "Logistics", "EdTech", "Manufacturing"]
SEGMENTS = ["SMB", "Mid-Market", "Enterprise"]
COUNTRIES_REGIONS = [
    ("India", "APAC", "INR"),
    ("United States", "NA", "USD"),
    ("United Kingdom", "EMEA", "EUR"),
    ("Germany", "EMEA", "EUR"),
    ("Singapore", "APAC", "USD"),
    ("Canada", "NA", "USD"),
]
TEAMS = ["Inbound SDR", "Outbound BDR", "Mid-Market AE", "Enterprise AE"]
TERRITORIES = ["APAC-North", "APAC-South", "NA-East", "NA-West", "EMEA-Central", "UK-IE"]
DEAL_STAGES = ["Discovery", "Qualified", "Proposal", "Negotiation", "Closed Won", "Closed Lost"]
CALL_OUTCOMES = ["Connected", "Voicemail", "No Answer", "Follow-Up Scheduled", "Disqualified"]
INVOICE_STATUSES = ["Draft", "Sent", "Paid", "Overdue", "Void"]
IST = timezone(timedelta(hours=5, minutes=30))


def _format_messy_amount(amount: float, currency: str, rng: random.Random, make_dirty: bool) -> str | None:
    """Format monetary values cleanly, or inject real-world CRM formatting bugs."""
    if not make_dirty:
        return f"{amount:.2f}"

    bug = rng.choice(["symbol_comma", "currency_prefix", "negative", "null", "zero_text"])
    if bug == "symbol_comma":
        symbol = {"USD": "$", "INR": "₹", "EUR": "€"}.get(currency, "$")
        return f"{symbol}{amount:,.2f}"
    if bug == "currency_prefix":
        return f"{currency} {amount:,.0f}"
    if bug == "negative":
        return f"{-abs(amount):.2f}"
    if bug == "null":
        return None
    return "TBD"


def _format_timestamp(dt: datetime, rng: random.Random, make_dirty: bool) -> str:
    """Return ISO-8601 UTC normally, or inject mixed timezone / naive / invalid strings."""
    if not make_dirty:
        return dt.astimezone(timezone.utc).isoformat()

    bug = rng.choice(["ist", "naive", "slash_format", "invalid"])
    if bug == "ist":
        return dt.astimezone(IST).isoformat()
    if bug == "naive":
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    if bug == "slash_format":
        return dt.strftime("%d/%m/%Y %H:%M")
    return "invalid_timestamp"


def _base_amount_for_segment(segment: str, currency: str, rng: random.Random) -> float:
    base_usd = {
        "SMB": rng.uniform(1_500, 8_000),
        "Mid-Market": rng.uniform(10_000, 45_000),
        "Enterprise": rng.uniform(50_000, 180_000),
    }[segment]
    rate = {"USD": 1.0, "EUR": 0.92, "INR": 84.0}[currency]
    return round(base_usd * rate, 2)


def generate_initial(run_date: datetime, seed: int) -> None:
    rng = random.Random(seed)
    fake = Faker()
    Faker.seed(seed)

    out_dir = RAW_DIR / "initial"
    out_dir.mkdir(parents=True, exist_ok=True)
    stats: dict[str, int] = {}

    start_dt = run_date - timedelta(days=180)

    # 1. Sales reps (25 reps)
    reps: list[dict] = []
    for i in range(1, 26):
        name = fake.name()
        team = rng.choice(TEAMS)
        email = f"{name.lower().replace(' ', '.')}@acme-sales.example"
        if rng.random() < 0.08:
            email = None  # missing email bug
        reps.append(
            {
                "rep_id": f"REP-{i:03d}",
                "rep_name": name,
                "email": email,
                "team": team,
                "territory": rng.choice(TERRITORIES),
                "monthly_quota_usd": rng.choice([25_000, 40_000, 75_000, 120_000]),
                "is_active": rng.random() > 0.08,
                "updated_at": (start_dt + timedelta(days=rng.randint(0, 30))).isoformat(),
            }
        )
    reps_df = pd.DataFrame(reps)
    # Inject 1 exact duplicate rep row
    reps_df = pd.concat([reps_df, reps_df.sample(1, random_state=seed)], ignore_index=True)
    reps_df.to_csv(out_dir / "sales_reps.csv", index=False)
    stats["sales_reps_rows"] = len(reps_df)

    # 2. Accounts (250 B2B companies)
    accounts: list[dict] = []
    for i in range(1, 251):
        country, region, currency = rng.choice(COUNTRIES_REGIONS)
        created = start_dt + timedelta(days=rng.randint(0, 120), hours=rng.randint(0, 23))
        updated = created + timedelta(days=rng.randint(0, 30))
        company = fake.company()
        if rng.random() < 0.05:
            company = f"  {company.upper()}  "  # whitespace + casing inconsistency
        accounts.append(
            {
                "account_id": f"ACC-{i:04d}",
                "company_name": company,
                "industry": rng.choice(INDUSTRIES) if rng.random() > 0.04 else None,
                "segment": rng.choice(SEGMENTS),
                "country": country,
                "region": region,
                "default_currency": currency,
                "created_at": created.isoformat(),
                "updated_at": updated.isoformat(),
            }
        )
    accounts_df = pd.DataFrame(accounts)
    # Inject 5 duplicate accounts (exact copies)
    dup_accounts = accounts_df.sample(5, random_state=seed)
    accounts_df = pd.concat([accounts_df, dup_accounts], ignore_index=True)
    accounts_df.to_csv(out_dir / "accounts.csv", index=False)
    stats["accounts_rows"] = len(accounts_df)
    stats["accounts_injected_dupes"] = len(dup_accounts)

    # 3. Deals (800 deals, written to Parquet)
    deals: list[dict] = []
    won_deal_ids: list[tuple[str, float, str, datetime]] = []
    for i in range(1, 801):
        acc = rng.choice(accounts)
        rep = rng.choice(reps)
        stage = rng.choices(DEAL_STAGES, weights=[18, 22, 18, 12, 18, 12])[0]
        currency = acc["default_currency"]
        clean_amount = _base_amount_for_segment(acc["segment"], currency, rng)
        created = start_dt + timedelta(days=rng.randint(0, 175), hours=rng.randint(0, 23))
        updated = min(run_date, created + timedelta(days=rng.randint(1, 45)))
        close_date = (updated + timedelta(days=rng.randint(-5, 30))).date().isoformat()

        is_dirty_amt = rng.random() < 0.10
        amount_raw = _format_messy_amount(clean_amount, currency, rng, make_dirty=is_dirty_amt)
        raw_stage = stage if rng.random() > 0.03 else None
        if rng.random() < 0.04 and raw_stage:
            raw_stage = raw_stage.lower()  # casing inconsistency

        deal_id = f"DEAL-{i:05d}"
        deals.append(
            {
                "deal_id": deal_id,
                "account_id": acc["account_id"],
                "rep_id": rep["rep_id"],
                "stage": raw_stage,
                "amount_raw": amount_raw,
                "currency": currency if rng.random() > 0.04 else currency.lower(),
                "close_date": close_date,
                "created_at": created.isoformat(),
                "updated_at": updated.isoformat(),
            }
        )
        if stage == "Closed Won":
            won_deal_ids.append((deal_id, clean_amount, currency, updated))

    deals_df = pd.DataFrame(deals)
    # Explicit string dtype so Parquet handles nulls + messy strings cleanly
    for col in ["deal_id", "account_id", "rep_id", "stage", "amount_raw", "currency", "close_date", "created_at", "updated_at"]:
        deals_df[col] = deals_df[col].astype("string")

    dup_deals = deals_df.sample(24, random_state=seed)
    deals_df = pd.concat([deals_df, dup_deals], ignore_index=True)
    deals_df.to_parquet(out_dir / "deals.parquet", index=False)
    stats["deals_rows"] = len(deals_df)
    stats["deals_injected_dupes"] = len(dup_deals)

    # 4. Sales Calls (2,000 events, written to JSONL)
    calls_path = out_dir / "calls.jsonl"
    call_count = 0
    orphan_calls = 0
    with calls_path.open("w", encoding="utf-8") as fh:
        for i in range(1, 2001):
            deal = rng.choice(deals)
            is_orphan = rng.random() < 0.02
            if is_orphan:
                orphan_calls += 1
            called_dt = start_dt + timedelta(days=rng.randint(0, 179), hours=rng.randint(8, 20), minutes=rng.randint(0, 59))
            duration = rng.randint(20, 2400) if rng.random() > 0.03 else -15  # negative duration bug
            record = {
                "call_id": f"CALL-{i:06d}",
                "deal_id": "DEAL-99999" if is_orphan else deal["deal_id"],
                "rep_id": deal["rep_id"],
                "duration_sec": duration,
                "outcome": rng.choice(CALL_OUTCOMES),
                "called_at": _format_timestamp(called_dt, rng, make_dirty=(rng.random() < 0.12)),
                "notes": fake.sentence(nb_words=8) if rng.random() > 0.15 else None,
            }
            fh.write(json.dumps(record) + "\n")
            call_count += 1
            # Inject ~1.5% duplicate call events
            if rng.random() < 0.015:
                fh.write(json.dumps(record) + "\n")
                call_count += 1
    stats["calls_rows"] = call_count
    stats["calls_orphan_fks"] = orphan_calls

    # 5. Invoices (1 per Closed Won deal + partial/orphan rows)
    invoices: list[dict] = []
    orphan_invoices = 0
    for idx, (deal_id, clean_amount, currency, won_dt) in enumerate(won_deal_ids, start=1):
        status = rng.choices(INVOICE_STATUSES, weights=[5, 20, 55, 15, 5])[0]
        billed_dt = min(run_date, won_dt + timedelta(days=rng.randint(1, 10)))
        paid_dt = (billed_dt + timedelta(days=rng.randint(1, 30))).date().isoformat() if status == "Paid" else None
        # Slight billing variance or negative credit memo
        billed_amount = round(clean_amount * rng.choice([1.0, 1.0, 1.0, 0.5, 1.05]), 2)
        if rng.random() < 0.03:
            billed_amount = -billed_amount
        invoices.append(
            {
                "invoice_id": f"INV-{idx:05d}",
                "deal_id": deal_id,
                "billed_amount": billed_amount,
                "currency": currency,
                "status": status,
                "billed_date": billed_dt.date().isoformat(),
                "paid_date": paid_dt,
                "updated_at": billed_dt.isoformat(),
            }
        )

    # Inject 8 orphan invoices referencing non-existent deals
    for j in range(1, 9):
        orphan_invoices += 1
        invoices.append(
            {
                "invoice_id": f"INV-ORPH-{j:03d}",
                "deal_id": f"DEAL-888{j:02d}",
                "billed_amount": round(rng.uniform(1000, 15000), 2),
                "currency": "USD",
                "status": "Sent",
                "billed_date": run_date.date().isoformat(),
                "paid_date": None,
                "updated_at": run_date.isoformat(),
            }
        )

    invoices_df = pd.DataFrame(invoices)
    invoices_df = pd.concat([invoices_df, invoices_df.sample(5, random_state=seed)], ignore_index=True)
    invoices_df.to_csv(out_dir / "invoices.csv", index=False)
    stats["invoices_rows"] = len(invoices_df)
    stats["invoices_orphan_fks"] = orphan_invoices

    _print_summary("INITIAL BACKFILL", out_dir, stats)


def generate_incremental(run_date: datetime, seed: int) -> None:
    initial_dir = RAW_DIR / "initial"
    if not (initial_dir / "deals.parquet").exists():
        raise FileNotFoundError(
            "Initial dataset not found. Run: python src/generate_data.py --mode initial"
        )

    # Deterministic per run_date so re-running same date reproduces same batch
    day_seed = seed + int(run_date.strftime("%Y%m%d"))
    rng = random.Random(day_seed)
    fake = Faker()
    Faker.seed(day_seed)

    out_dir = RAW_DIR / f"incremental_{run_date.strftime('%Y-%m-%d')}"
    out_dir.mkdir(parents=True, exist_ok=True)
    stats: dict[str, int] = {}

    base_accounts = pd.read_csv(initial_dir / "accounts.csv").drop_duplicates("account_id")
    base_reps = pd.read_csv(initial_dir / "sales_reps.csv").drop_duplicates("rep_id")
    base_deals = pd.read_parquet(initial_dir / "deals.parquet").drop_duplicates("deal_id")

    # 1. Sales rep territory moves (2 reps change territory -> SCD Type 2 ready!)
    moved_reps = base_reps.sample(2, random_state=day_seed).copy()
    moved_reps["territory"] = moved_reps["territory"].apply(
        lambda t: rng.choice([x for x in TERRITORIES if x != t])
    )
    moved_reps["updated_at"] = run_date.isoformat()
    moved_reps.to_csv(out_dir / "sales_reps.csv", index=False)
    stats["sales_reps_territory_changes"] = len(moved_reps)

    # 2. New accounts (5 new companies)
    new_accounts = []
    start_num = len(base_accounts) + 1
    for offset in range(5):
        country, region, currency = rng.choice(COUNTRIES_REGIONS)
        new_accounts.append(
            {
                "account_id": f"ACC-{start_num + offset:04d}",
                "company_name": fake.company(),
                "industry": rng.choice(INDUSTRIES),
                "segment": rng.choice(SEGMENTS),
                "country": country,
                "region": region,
                "default_currency": currency,
                "created_at": run_date.isoformat(),
                "updated_at": run_date.isoformat(),
            }
        )
    new_acc_df = pd.DataFrame(new_accounts)
    new_acc_df.to_csv(out_dir / "accounts.csv", index=False)
    stats["new_accounts"] = len(new_acc_df)

    # 3. Deal stage updates (15 existing open deals progress) + 10 brand new deals
    stage_next = {
        "Discovery": "Qualified",
        "Qualified": "Proposal",
        "Proposal": "Negotiation",
        "Negotiation": "Closed Won",
    }
    open_deals = base_deals[base_deals["stage"].str.title().isin(stage_next.keys())].copy()
    sample_n = min(15, len(open_deals))
    updated_deals = open_deals.sample(sample_n, random_state=day_seed).copy()
    updated_deals["stage"] = updated_deals["stage"].str.title().map(stage_next)
    updated_deals["updated_at"] = run_date.isoformat()

    new_deals = []
    deal_start = 9000 + int(run_date.strftime("%j")) * 10
    all_acc_ids = base_accounts["account_id"].tolist() + [a["account_id"] for a in new_accounts]
    all_rep_ids = base_reps["rep_id"].tolist()
    for offset in range(10):
        currency = rng.choice(["USD", "INR", "EUR"])
        amt = _base_amount_for_segment(rng.choice(SEGMENTS), currency, rng)
        new_deals.append(
            {
                "deal_id": f"DEAL-{deal_start + offset:05d}",
                "account_id": rng.choice(all_acc_ids),
                "rep_id": rng.choice(all_rep_ids),
                "stage": rng.choice(["Discovery", "Qualified"]),
                "amount_raw": _format_messy_amount(amt, currency, rng, make_dirty=(rng.random() < 0.2)),
                "currency": currency,
                "close_date": (run_date + timedelta(days=rng.randint(15, 60))).date().isoformat(),
                "created_at": run_date.isoformat(),
                "updated_at": run_date.isoformat(),
            }
        )
    deals_delta = pd.concat([updated_deals, pd.DataFrame(new_deals)], ignore_index=True)
    for col in deals_delta.columns:
        deals_delta[col] = deals_delta[col].astype("string")
    # Add 2 duplicate delta rows
    deals_delta = pd.concat([deals_delta, deals_delta.sample(2, random_state=day_seed)], ignore_index=True)
    deals_delta.to_parquet(out_dir / "deals.parquet", index=False)
    stats["updated_deals"] = len(updated_deals)
    stats["new_deals"] = len(new_deals)
    stats["deals_delta_total_rows"] = len(deals_delta)

    # 4. Calls for the day (40 calls, including late-arriving calls from 2 days prior)
    calls_path = out_dir / "calls.jsonl"
    delta_deal_ids = deals_delta["deal_id"].unique().tolist()
    with calls_path.open("w", encoding="utf-8") as fh:
        for i in range(1, 41):
            is_late = i <= 5
            ts = run_date - timedelta(days=2) if is_late else run_date
            ts = ts + timedelta(hours=rng.randint(0, 12), minutes=rng.randint(0, 59))
            record = {
                "call_id": f"CALL-{run_date.strftime('%Y%m%d')}-{i:03d}",
                "deal_id": rng.choice(delta_deal_ids),
                "rep_id": rng.choice(all_rep_ids),
                "duration_sec": rng.randint(45, 1800),
                "outcome": rng.choice(CALL_OUTCOMES),
                "called_at": _format_timestamp(ts, rng, make_dirty=(rng.random() < 0.1)),
                "notes": fake.sentence(nb_words=7),
            }
            fh.write(json.dumps(record) + "\n")
    stats["calls_delta_rows"] = 40

    # 5. Invoices for newly Closed Won deals
    newly_won = updated_deals[updated_deals["stage"] == "Closed Won"]
    inv_rows = []
    for i, row in enumerate(newly_won.itertuples(index=False), start=1):
        inv_rows.append(
            {
                "invoice_id": f"INV-{run_date.strftime('%Y%m%d')}-{i:03d}",
                "deal_id": row.deal_id,
                "billed_amount": round(rng.uniform(5000, 60000), 2),
                "currency": (row.currency or "USD").upper(),
                "status": "Sent",
                "billed_date": run_date.date().isoformat(),
                "paid_date": None,
                "updated_at": run_date.isoformat(),
            }
        )
    pd.DataFrame(inv_rows).to_csv(out_dir / "invoices.csv", index=False)
    stats["invoices_delta_rows"] = len(inv_rows)

    _print_summary(f"INCREMENTAL ({run_date.date()})", out_dir, stats)


def _print_summary(label: str, out_dir: Path, stats: dict[str, int]) -> None:
    print(f"\n=== {label} ===")
    print(f"Output directory: {out_dir}")
    for k, v in stats.items():
        print(f"  {k:<32} {v}")
    print()


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate messy B2B sales datasets.")
    parser.add_argument("--mode", choices=["initial", "incremental"], required=True)
    parser.add_argument(
        "--run-date",
        default="2026-12-29",
        help="Reference date in YYYY-MM-DD format (UTC).",
    )
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility.")
    args = parser.parse_args()

    run_dt = datetime.strptime(args.run_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if args.mode == "initial":
        generate_initial(run_dt, args.seed)
    else:
        generate_incremental(run_dt, args.seed)


if __name__ == "__main__":
    main()
