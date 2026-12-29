"""Tests for idempotent Bronze ingestion, dead-letter routing, and schema contracts."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb
import pytest

from src.ingest import ingest_batch


def _write_mini_batch(batch_dir: Path, include_bad_json: bool = False, drop_col: bool = False) -> None:
    batch_dir.mkdir(parents=True, exist_ok=True)

    # accounts.csv
    if drop_col:
        (batch_dir / "accounts.csv").write_text(
            "account_id,company_name\nACC-0001,Acme\n",
            encoding="utf-8",
        )
    else:
        (batch_dir / "accounts.csv").write_text(
            "account_id,company_name,industry,segment,country,region,default_currency,created_at,updated_at\n"
            "ACC-0001,Acme Corp,SaaS,SMB,India,APAC,INR,2026-01-01T00:00:00+00:00,2026-01-02T00:00:00+00:00\n"
            ",Missing PK Co,SaaS,SMB,India,APAC,INR,2026-01-01T00:00:00+00:00,2026-01-02T00:00:00+00:00\n",
            encoding="utf-8",
        )

    # calls.jsonl
    call_lines = [
        json.dumps(
            {
                "call_id": "CALL-1",
                "deal_id": "DEAL-1",
                "rep_id": "REP-1",
                "duration_sec": 300,
                "outcome": "Connected",
                "called_at": "2026-01-02T10:00:00+00:00",
                "notes": "Good call",
            }
        ),
        json.dumps(
            {
                "call_id": "CALL-2",
                "deal_id": "DEAL-1",
                "rep_id": "REP-1",
                "duration_sec": -25,
                "outcome": "Connected",
                "called_at": "2026-01-02T10:05:00+00:00",
                "notes": "Negative duration bug",
            }
        ),
    ]
    if include_bad_json:
        call_lines.append("{corrupt json line!!")
    (batch_dir / "calls.jsonl").write_text("\n".join(call_lines) + "\n", encoding="utf-8")


def test_idempotent_rerun_creates_zero_duplicates(tmp_path: Path) -> None:
    batch_dir = tmp_path / "initial"
    db_path = tmp_path / "test_dw.duckdb"
    _write_mini_batch(batch_dir)

    first = ingest_batch(batch_dir, db_path=db_path)
    second = ingest_batch(batch_dir, db_path=db_path)

    assert all(r["status"] == "SUCCESS" for r in first)
    assert all(r["status"] == "SKIPPED_DUPLICATE" for r in second)

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM bronze.accounts").fetchone()[0] == 1
        assert con.execute("SELECT COUNT(*) FROM bronze.calls").fetchone()[0] == 1
        assert con.execute("SELECT COUNT(*) FROM bronze.quarantine_records").fetchone()[0] == 2
    finally:
        con.close()


def test_force_reload_replaces_batch_without_duplicating(tmp_path: Path) -> None:
    batch_dir = tmp_path / "initial"
    db_path = tmp_path / "test_dw.duckdb"
    _write_mini_batch(batch_dir)

    ingest_batch(batch_dir, db_path=db_path)
    forced = ingest_batch(batch_dir, db_path=db_path, force=True)

    assert all(r["status"] == "SUCCESS" for r in forced)

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        assert con.execute("SELECT COUNT(*) FROM bronze.accounts").fetchone()[0] == 1
        assert con.execute("SELECT COUNT(*) FROM bronze.calls").fetchone()[0] == 1
        assert con.execute("SELECT COUNT(*) FROM bronze.quarantine_records").fetchone()[0] == 2
    finally:
        con.close()


def test_malformed_json_is_quarantined_without_crashing(tmp_path: Path) -> None:
    batch_dir = tmp_path / "batch_bad_json"
    db_path = tmp_path / "test_dw.duckdb"
    _write_mini_batch(batch_dir, include_bad_json=True)

    ingest_batch(batch_dir, db_path=db_path)

    con = duckdb.connect(str(db_path), read_only=True)
    try:
        reasons = [
            r[0]
            for r in con.execute(
                "SELECT rejection_reason FROM bronze.quarantine_records WHERE source_table = 'calls'"
            ).fetchall()
        ]
        assert any("malformed_json" in r for r in reasons)
        assert any("negative_duration_sec" in r for r in reasons)
        assert con.execute("SELECT COUNT(*) FROM bronze.calls").fetchone()[0] == 1
    finally:
        con.close()


def test_schema_contract_failure_raises_value_error(tmp_path: Path) -> None:
    batch_dir = tmp_path / "bad_schema"
    db_path = tmp_path / "test_dw.duckdb"
    _write_mini_batch(batch_dir, drop_col=True)

    with pytest.raises(ValueError, match="missing required columns"):
        ingest_batch(batch_dir, db_path=db_path)
