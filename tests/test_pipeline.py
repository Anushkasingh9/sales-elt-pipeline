"""Unit tests for pipeline orchestration helpers (retries, date backfill ranges)."""

from __future__ import annotations

import pytest

from src.pipeline import iter_dates, run_with_retries


def test_iter_dates_inclusive_range() -> None:
    dates = iter_dates("2026-12-28", "2026-12-30")
    assert [d.strftime("%Y-%m-%d") for d in dates] == [
        "2026-12-28",
        "2026-12-29",
        "2026-12-30",
    ]


def test_iter_dates_rejects_reversed_range() -> None:
    with pytest.raises(ValueError, match="must be >="):
        iter_dates("2026-12-30", "2026-12-28")


def test_run_with_retries_recovers_from_transient_error() -> None:
    state = {"attempts": 0}

    def flaky() -> str:
        state["attempts"] += 1
        if state["attempts"] < 3:
            raise RuntimeError("temporary glitch")
        return "ok"

    result = run_with_retries(flaky, "flaky_step", max_retries=2, base_delay_sec=0.01)
    assert result == "ok"
    assert state["attempts"] == 3


def test_run_with_retries_raises_after_exhausting_attempts() -> None:
    def always_fails() -> str:
        raise RuntimeError("permanent failure")

    with pytest.raises(RuntimeError, match="permanent failure"):
        run_with_retries(always_fails, "bad_step", max_retries=1, base_delay_sec=0.01)
