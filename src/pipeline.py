"""End-to-end ELT pipeline orchestrator with retries, structured logging, and backfill CLI.

Runs the full Medallion workflow in one command:
  1. Generate raw batch(es) if requested (--generate-initial / --start-date .. --end-date)
  2. Idempotent Bronze ingestion into DuckDB (src/ingest.py)
  3. dbt seed   (reference FX rates)
  4. dbt run    (Silver views + Gold Star Schema tables)
  5. dbt snapshot (SCD Type 2 history for deals & sales reps)
  6. dbt test   (all schema, relationship & reconciliation tests)

Lightweight by design: zero always-on daemon RAM (ideal for 8 GB laptops & GitHub Actions cron).
"""

from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, TypeVar

from src.generate_data import generate_incremental, generate_initial
from src.ingest import DEFAULT_DB_PATH, DEFAULT_RAW_DIR, discover_batches, ingest_batch

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DBT_DIR = PROJECT_ROOT / "dbt_sales"
T = TypeVar("T")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("sales_elt")


@dataclass
class StepResult:
    name: str
    status: str
    duration_sec: float
    detail: str = ""


def run_with_retries(
    func: Callable[[], T],
    step_name: str,
    max_retries: int = 2,
    base_delay_sec: float = 1.0,
) -> T:
    """Execute a callable with exponential backoff on transient failures."""
    attempt = 0
    while True:
        attempt += 1
        try:
            return func()
        except Exception as exc:
            if attempt > max_retries:
                log.error("%s failed after %d attempt(s): %s", step_name, attempt, exc)
                raise
            delay = base_delay_sec * (2 ** (attempt - 1))
            log.warning(
                "%s failed (attempt %d/%d): %s — retrying in %.1fs",
                step_name,
                attempt,
                max_retries + 1,
                exc,
                delay,
            )
            time.sleep(delay)


def iter_dates(start_date: str, end_date: str) -> list[datetime]:
    """Return inclusive list of UTC dates between start_date and end_date (YYYY-MM-DD)."""
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    end_dt = datetime.strptime(end_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    if end_dt < start_dt:
        raise ValueError(f"end-date ({end_date}) must be >= start-date ({start_date})")
    dates: list[datetime] = []
    cur = start_dt
    while cur <= end_dt:
        dates.append(cur)
        cur += timedelta(days=1)
    return dates


def _dbt_executable() -> str:
    """Locate dbt inside the active virtual environment (cross-platform)."""
    scripts_dir = Path(sys.executable).parent
    for name in ("dbt.exe", "dbt"):
        candidate = scripts_dir / name
        if candidate.exists():
            return str(candidate)
    return "dbt"


def run_dbt_command(subcommand: str) -> None:
    cmd = [_dbt_executable(), subcommand, "--profiles-dir", "."]
    env = os.environ.copy()
    env.setdefault("DBT_SEND_ANONYMOUS_USAGE_STATS", "false")
    log.info("Running: %s", " ".join(cmd))
    proc = subprocess.run(cmd, cwd=DBT_DIR, text=True, capture_output=True, env=env)
    if proc.returncode != 0:
        tail = "\n".join((proc.stdout + "\n" + proc.stderr).splitlines()[-25:])
        raise RuntimeError(f"dbt {subcommand} failed (exit {proc.returncode}):\n{tail}")


def _print_summary(results: list[StepResult], total_sec: float) -> None:
    print("\n=== PIPELINE EXECUTION SUMMARY ===")
    print(f"  {'step':<28} {'status':<10} {'time(s)':>8}  detail")
    print("  " + "-" * 74)
    for r in results:
        print(f"  {r.name:<28} {r.status:<10} {r.duration_sec:>8.2f}  {r.detail}")
    print("  " + "-" * 74)
    print(f"  {'TOTAL':<28} {'OK':<10} {total_sec:>8.2f}\n")


def run_pipeline(
    generate_initial_flag: bool = False,
    start_date: str | None = None,
    end_date: str | None = None,
    seed: int = 42,
    raw_dir: Path = DEFAULT_RAW_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    force_ingest: bool = False,
    skip_dbt: bool = False,
    max_retries: int = 2,
) -> list[StepResult]:
    t0_all = time.perf_counter()
    results: list[StepResult] = []

    def execute_step(name: str, fn: Callable[[], str]) -> None:
        t0 = time.perf_counter()
        detail = run_with_retries(fn, name, max_retries=max_retries)
        results.append(StepResult(name, "SUCCESS", time.perf_counter() - t0, detail))

    # 1. Optional data generation / backfill simulation
    if generate_initial_flag:
        def _gen_init() -> str:
            generate_initial(datetime(2026, 12, 29, tzinfo=timezone.utc), seed=seed)
            return "initial backfill generated"

        execute_step("generate: initial", _gen_init)

    if start_date:
        end_str = end_date or start_date
        dates = iter_dates(start_date, end_str)
        for dt in dates:
            date_label = dt.strftime("%Y-%m-%d")

            def _gen_inc(run_dt: datetime = dt) -> str:
                generate_incremental(run_dt, seed=seed)
                return f"delta drop created"

            execute_step(f"generate: {date_label}", _gen_inc)

    # 2. Idempotent Bronze ingestion (all batches in chronological order)
    def _ingest_all() -> str:
        batches = discover_batches(raw_dir, "all")
        loaded = 0
        quarantined = 0
        skipped = 0
        for b in batches:
            for item in ingest_batch(b, db_path=db_path, force=force_ingest):
                loaded += item["loaded"]
                quarantined += item["quarantined"]
                if item["status"] == "SKIPPED_DUPLICATE":
                    skipped += 1
        return f"loaded={loaded}, quarantined={quarantined}, skipped_files={skipped}"

    execute_step("ingest: bronze", _ingest_all)

    # 3. dbt transformations, SCD Type 2 snapshots & tests
    if not skip_dbt:
        for cmd in ("seed", "run", "snapshot", "test"):
            execute_step(
                f"dbt: {cmd}",
                lambda c=cmd: (run_dbt_command(c) or f"dbt {c} passed"),
            )

    _print_summary(results, time.perf_counter() - t0_all)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the end-to-end B2B Sales ELT pipeline.")
    parser.add_argument(
        "--generate-initial",
        action="store_true",
        help="Generate initial 6-month historical dataset before running.",
    )
    parser.add_argument(
        "--start-date",
        help="Start date (YYYY-MM-DD) for incremental/backfill daily batch generation.",
    )
    parser.add_argument(
        "--end-date",
        help="End date (YYYY-MM-DD, inclusive). Defaults to --start-date.",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--force-ingest", action="store_true")
    parser.add_argument("--skip-dbt", action="store_true")
    parser.add_argument("--retries", type=int, default=2)
    args = parser.parse_args()

    run_pipeline(
        generate_initial_flag=args.generate_initial,
        start_date=args.start_date,
        end_date=args.end_date,
        seed=args.seed,
        force_ingest=args.force_ingest,
        skip_dbt=args.skip_dbt,
        max_retries=args.retries,
    )


if __name__ == "__main__":
    main()
