"""Idempotent Bronze layer loader into DuckDB with schema checks & dead-letter quarantine.

Key Data Engineering patterns demonstrated:
  - Audit metadata columns (_batch_id, _source_file, _file_sha256, _ingested_at)
  - Idempotency via SHA-256 file hashing + bronze.ingestion_runs ledger
  - Atomic per-table loads using DuckDB transactions (no partial-load corruption)
  - Schema contract validation (fail fast if required columns are missing)
  - Dead-letter quarantine (bronze.quarantine_records) for structurally invalid rows
    (e.g., malformed JSON lines, missing primary keys, impossible negative call durations).
    Fixable formatting issues (currency symbols, mixed casing, duplicates) remain in Bronze
    so Silver/dbt transformations can clean, standardize, and audit them transparently.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_RAW_DIR = PROJECT_ROOT / "data" / "raw"
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "warehouse" / "sales_dw.duckdb"


@dataclass(frozen=True)
class TableContract:
    table_name: str
    filename: str
    file_format: str  # "csv" | "parquet" | "jsonl"
    required_columns: tuple[str, ...]
    primary_key: str
    column_types: dict[str, str]


CONTRACTS: tuple[TableContract, ...] = (
    TableContract(
        table_name="accounts",
        filename="accounts.csv",
        file_format="csv",
        required_columns=(
            "account_id",
            "company_name",
            "industry",
            "segment",
            "country",
            "region",
            "default_currency",
            "created_at",
            "updated_at",
        ),
        primary_key="account_id",
        column_types={
            "account_id": "VARCHAR",
            "company_name": "VARCHAR",
            "industry": "VARCHAR",
            "segment": "VARCHAR",
            "country": "VARCHAR",
            "region": "VARCHAR",
            "default_currency": "VARCHAR",
            "created_at": "VARCHAR",
            "updated_at": "VARCHAR",
        },
    ),
    TableContract(
        table_name="sales_reps",
        filename="sales_reps.csv",
        file_format="csv",
        required_columns=(
            "rep_id",
            "rep_name",
            "email",
            "team",
            "territory",
            "monthly_quota_usd",
            "is_active",
            "updated_at",
        ),
        primary_key="rep_id",
        column_types={
            "rep_id": "VARCHAR",
            "rep_name": "VARCHAR",
            "email": "VARCHAR",
            "team": "VARCHAR",
            "territory": "VARCHAR",
            "monthly_quota_usd": "DOUBLE",
            "is_active": "BOOLEAN",
            "updated_at": "VARCHAR",
        },
    ),
    TableContract(
        table_name="deals",
        filename="deals.parquet",
        file_format="parquet",
        required_columns=(
            "deal_id",
            "account_id",
            "rep_id",
            "stage",
            "amount_raw",
            "currency",
            "close_date",
            "created_at",
            "updated_at",
        ),
        primary_key="deal_id",
        column_types={
            "deal_id": "VARCHAR",
            "account_id": "VARCHAR",
            "rep_id": "VARCHAR",
            "stage": "VARCHAR",
            "amount_raw": "VARCHAR",
            "currency": "VARCHAR",
            "close_date": "VARCHAR",
            "created_at": "VARCHAR",
            "updated_at": "VARCHAR",
        },
    ),
    TableContract(
        table_name="calls",
        filename="calls.jsonl",
        file_format="jsonl",
        required_columns=(
            "call_id",
            "deal_id",
            "rep_id",
            "duration_sec",
            "outcome",
            "called_at",
            "notes",
        ),
        primary_key="call_id",
        column_types={
            "call_id": "VARCHAR",
            "deal_id": "VARCHAR",
            "rep_id": "VARCHAR",
            "duration_sec": "BIGINT",
            "outcome": "VARCHAR",
            "called_at": "VARCHAR",
            "notes": "VARCHAR",
        },
    ),
    TableContract(
        table_name="invoices",
        filename="invoices.csv",
        file_format="csv",
        required_columns=(
            "invoice_id",
            "deal_id",
            "billed_amount",
            "currency",
            "status",
            "billed_date",
            "paid_date",
            "updated_at",
        ),
        primary_key="invoice_id",
        column_types={
            "invoice_id": "VARCHAR",
            "deal_id": "VARCHAR",
            "billed_amount": "DOUBLE",
            "currency": "VARCHAR",
            "status": "VARCHAR",
            "billed_date": "VARCHAR",
            "paid_date": "VARCHAR",
            "updated_at": "VARCHAR",
        },
    ),
)


def compute_sha256(file_path: Path) -> str:
    """Return SHA-256 hex digest for a file (used for idempotency tracking)."""
    digest = hashlib.sha256()
    with file_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def ensure_bronze_schema(con: duckdb.DuckDBPyConnection) -> None:
    """Create the bronze schema, raw tables, quarantine table, and run ledger."""
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")

    for contract in CONTRACTS:
        cols_sql = ",\n    ".join(
            f"{col} {dtype}" for col, dtype in contract.column_types.items()
        )
        con.execute(
            f"""
            CREATE TABLE IF NOT EXISTS bronze.{contract.table_name} (
                {cols_sql},
                _batch_id VARCHAR NOT NULL,
                _source_file VARCHAR NOT NULL,
                _file_sha256 VARCHAR NOT NULL,
                _ingested_at TIMESTAMPTZ NOT NULL
            )
            """
        )

    con.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.quarantine_records (
            batch_id VARCHAR NOT NULL,
            source_table VARCHAR NOT NULL,
            source_file VARCHAR NOT NULL,
            rejection_reason VARCHAR NOT NULL,
            raw_payload VARCHAR NOT NULL,
            quarantined_at TIMESTAMPTZ NOT NULL
        )
        """
    )

    con.execute(
        """
        CREATE TABLE IF NOT EXISTS bronze.ingestion_runs (
            batch_id VARCHAR NOT NULL,
            table_name VARCHAR NOT NULL,
            source_file VARCHAR NOT NULL,
            file_sha256 VARCHAR NOT NULL,
            rows_read BIGINT NOT NULL,
            rows_loaded BIGINT NOT NULL,
            rows_quarantined BIGINT NOT NULL,
            status VARCHAR NOT NULL,
            ingested_at TIMESTAMPTZ NOT NULL
        )
        """
    )


def _is_blank(val: Any) -> bool:
    if val is None:
        return True
    if isinstance(val, float) and pd.isna(val):
        return True
    try:
        if pd.isna(val):
            return True
    except (TypeError, ValueError):
        pass
    return str(val).strip() == ""


def _to_json_payload(record: Any) -> str:
    if isinstance(record, str):
        return record
    clean: dict[str, Any] = {}
    for k, v in record.items():
        try:
            clean[k] = None if pd.isna(v) else v
        except (TypeError, ValueError):
            clean[k] = v
    return json.dumps(clean, ensure_ascii=False, default=str)


def _read_and_split_records(
    contract: TableContract, file_path: Path
) -> tuple[list[dict[str, Any]], list[tuple[str, str]], int]:
    """Read raw file, enforce schema contract, and split valid vs quarantined rows.

    Returns:
        (valid_rows, quarantined_rows[(reason, raw_payload)], total_rows_read)
    """
    valid: list[dict[str, Any]] = []
    quarantined: list[tuple[str, str]] = []
    total_read = 0

    if contract.file_format == "csv":
        with file_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            headers = set(reader.fieldnames or [])
            _validate_columns(contract, headers)
            for row in reader:
                total_read += 1
                norm_row = {col: (None if _is_blank(row.get(col)) else row.get(col)) for col in contract.required_columns}
                reason = _validate_row(contract, norm_row)
                if reason:
                    quarantined.append((reason, _to_json_payload(norm_row)))
                else:
                    valid.append(_cast_python_types(contract, norm_row))

    elif contract.file_format == "parquet":
        df = pd.read_parquet(file_path)
        _validate_columns(contract, set(df.columns))
        for rec in df.to_dict(orient="records"):
            total_read += 1
            norm_row = {col: (None if _is_blank(rec.get(col)) else rec.get(col)) for col in contract.required_columns}
            reason = _validate_row(contract, norm_row)
            if reason:
                quarantined.append((reason, _to_json_payload(norm_row)))
            else:
                valid.append(_cast_python_types(contract, norm_row))

    elif contract.file_format == "jsonl":
        seen_keys: set[str] = set()
        with file_path.open("r", encoding="utf-8") as fh:
            for raw_line in fh:
                line = raw_line.strip()
                if not line:
                    continue
                total_read += 1
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError as exc:
                    quarantined.append((f"malformed_json: {exc.msg}", line))
                    continue

                if not isinstance(obj, dict):
                    quarantined.append(("malformed_json: expected JSON object", line))
                    continue

                seen_keys.update(obj.keys())
                # Validate required columns on every JSON object
                missing = [c for c in contract.required_columns if c not in obj]
                if missing:
                    quarantined.append((f"missing_columns: {','.join(missing)}", line))
                    continue

                norm_row = {col: (None if _is_blank(obj.get(col)) else obj.get(col)) for col in contract.required_columns}
                reason = _validate_row(contract, norm_row)
                if reason:
                    quarantined.append((reason, line))
                else:
                    valid.append(_cast_python_types(contract, norm_row))

        if total_read > 0 and not seen_keys:
            raise ValueError(f"{file_path.name}: no valid JSON objects found in file.")
    else:
        raise ValueError(f"Unsupported format: {contract.file_format}")

    return valid, quarantined, total_read


def _validate_columns(contract: TableContract, actual_cols: set[str]) -> None:
    missing = sorted(set(contract.required_columns) - actual_cols)
    if missing:
        raise ValueError(
            f"Schema contract violation for {contract.table_name} ({contract.filename}): "
            f"missing required columns {missing}"
        )


def _validate_row(contract: TableContract, row: dict[str, Any]) -> str | None:
    """Return a rejection reason string if row violates a hard Bronze rule, else None."""
    pk = contract.primary_key
    if _is_blank(row.get(pk)):
        return f"missing_primary_key: {pk}"

    if contract.table_name == "deals" and _is_blank(row.get("account_id")):
        return "missing_foreign_key: account_id"

    if contract.table_name == "invoices" and _is_blank(row.get("deal_id")):
        return "missing_foreign_key: deal_id"

    if contract.table_name == "calls":
        if _is_blank(row.get("deal_id")):
            return "missing_foreign_key: deal_id"
        raw_dur = row.get("duration_sec")
        if raw_dur is not None:
            try:
                dur = int(float(raw_dur))
            except (TypeError, ValueError):
                return f"invalid_duration_sec: {raw_dur!r}"
            if dur < 0:
                return f"negative_duration_sec: {dur}"

    return None


def _cast_python_types(contract: TableContract, row: dict[str, Any]) -> dict[str, Any]:
    """Cast validated primitive values cleanly for DuckDB insertion."""
    out: dict[str, Any] = {}
    for col, dtype in contract.column_types.items():
        val = row.get(col)
        if val is None:
            out[col] = None
        elif dtype == "DOUBLE":
            out[col] = float(val)
        elif dtype == "BIGINT":
            out[col] = int(float(val))
        elif dtype == "BOOLEAN":
            if isinstance(val, bool):
                out[col] = val
            else:
                out[col] = str(val).strip().lower() in {"true", "1", "yes", "y"}
        else:
            out[col] = str(val)
    return out


def already_ingested(
    con: duckdb.DuckDBPyConnection, batch_id: str, table_name: str, file_sha256: str
) -> bool:
    row = con.execute(
        """
        SELECT COUNT(*)
        FROM bronze.ingestion_runs
        WHERE batch_id = ?
          AND table_name = ?
          AND file_sha256 = ?
          AND status = 'SUCCESS'
        """,
        [batch_id, table_name, file_sha256],
    ).fetchone()
    return bool(row and row[0] > 0)


def ingest_batch(
    batch_dir: Path,
    db_path: Path = DEFAULT_DB_PATH,
    force: bool = False,
) -> list[dict[str, Any]]:
    """Ingest all contracted files from a single raw batch directory into DuckDB."""
    if not batch_dir.exists():
        raise FileNotFoundError(f"Batch directory not found: {batch_dir}")

    batch_id = batch_dir.name
    db_path.parent.mkdir(parents=True, exist_ok=True)
    ingested_at = datetime.now(timezone.utc)
    results: list[dict[str, Any]] = []

    con = duckdb.connect(str(db_path))
    try:
        ensure_bronze_schema(con)

        for contract in CONTRACTS:
            file_path = batch_dir / contract.filename
            if not file_path.exists():
                continue

            file_sha = compute_sha256(file_path)
            if not force and already_ingested(con, batch_id, contract.table_name, file_sha):
                con.execute(
                    """
                    INSERT INTO bronze.ingestion_runs
                    VALUES (?, ?, ?, ?, 0, 0, 0, 'SKIPPED_DUPLICATE', ?)
                    """,
                    [batch_id, contract.table_name, file_path.name, file_sha, ingested_at],
                )
                results.append(
                    {
                        "batch_id": batch_id,
                        "table": contract.table_name,
                        "read": 0,
                        "loaded": 0,
                        "quarantined": 0,
                        "status": "SKIPPED_DUPLICATE",
                    }
                )
                continue

            valid_rows, quarantined_rows, total_read = _read_and_split_records(contract, file_path)
            cols = list(contract.column_types.keys())
            placeholders = ", ".join(["?"] * (len(cols) + 4))
            col_list = ", ".join(cols + ["_batch_id", "_source_file", "_file_sha256", "_ingested_at"])

            con.execute("BEGIN TRANSACTION")
            try:
                if force:
                    con.execute(
                        f"DELETE FROM bronze.{contract.table_name} WHERE _batch_id = ?",
                        [batch_id],
                    )
                    con.execute(
                        "DELETE FROM bronze.quarantine_records WHERE batch_id = ? AND source_table = ?",
                        [batch_id, contract.table_name],
                    )

                if valid_rows:
                    insert_tuples = [
                        tuple(r[c] for c in cols) + (batch_id, file_path.name, file_sha, ingested_at)
                        for r in valid_rows
                    ]
                    con.executemany(
                        f"INSERT INTO bronze.{contract.table_name} ({col_list}) VALUES ({placeholders})",
                        insert_tuples,
                    )

                if quarantined_rows:
                    q_tuples = [
                        (batch_id, contract.table_name, file_path.name, reason, payload, ingested_at)
                        for reason, payload in quarantined_rows
                    ]
                    con.executemany(
                        """
                        INSERT INTO bronze.quarantine_records
                        (batch_id, source_table, source_file, rejection_reason, raw_payload, quarantined_at)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        q_tuples,
                    )

                con.execute(
                    """
                    INSERT INTO bronze.ingestion_runs
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'SUCCESS', ?)
                    """,
                    [
                        batch_id,
                        contract.table_name,
                        file_path.name,
                        file_sha,
                        total_read,
                        len(valid_rows),
                        len(quarantined_rows),
                        ingested_at,
                    ],
                )
                con.execute("COMMIT")
            except Exception:
                con.execute("ROLLBACK")
                raise

            results.append(
                {
                    "batch_id": batch_id,
                    "table": contract.table_name,
                    "read": total_read,
                    "loaded": len(valid_rows),
                    "quarantined": len(quarantined_rows),
                    "status": "SUCCESS",
                }
            )
    finally:
        con.close()

    return results


def discover_batches(raw_dir: Path, batch_arg: str) -> list[Path]:
    if batch_arg != "all":
        return [raw_dir / batch_arg]
    dirs = [p for p in raw_dir.iterdir() if p.is_dir()]
    # Ensure 'initial' loads before 'incremental_*'
    dirs.sort(key=lambda p: (0 if p.name == "initial" else 1, p.name))
    return dirs


def _print_results(results: list[dict[str, Any]]) -> None:
    print(f"\n{'batch_id':<24} {'table':<12} {'read':>6} {'loaded':>8} {'quarantined':>12}  status")
    print("-" * 82)
    for r in results:
        print(
            f"{r['batch_id']:<24} {r['table']:<12} {r['read']:>6} {r['loaded']:>8} "
            f"{r['quarantined']:>12}  {r['status']}"
        )
    print()


def main() -> None:
    parser = argparse.ArgumentParser(description="Idempotent Bronze loader into DuckDB.")
    parser.add_argument(
        "--batch",
        default="all",
        help="Batch folder inside data/raw/ (e.g., initial, incremental_2026-12-29, or all).",
    )
    parser.add_argument("--raw-dir", type=Path, default=DEFAULT_RAW_DIR)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB_PATH)
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force reload of an already-ingested batch (replaces previous rows for that batch).",
    )
    args = parser.parse_args()

    all_results: list[dict[str, Any]] = []
    for batch_dir in discover_batches(args.raw_dir, args.batch):
        all_results.extend(ingest_batch(batch_dir, db_path=args.db, force=args.force))

    _print_results(all_results)
    print(f"Warehouse updated: {args.db}\n")


if __name__ == "__main__":
    main()
