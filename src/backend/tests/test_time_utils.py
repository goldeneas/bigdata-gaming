"""Tests for dt_to_utc."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from src.backend.analytics.time_utils import dt_to_utc


def test_dt_to_utc_normalizes_aware_datetime() -> None:
    local = datetime(
        2026,
        12,
        14,
        13,
        0,
        tzinfo=timezone(timedelta(hours=1)),
    )

    assert dt_to_utc(local) == datetime(
        2026,
        12,
        14,
        12,
        0,
        tzinfo=timezone.utc,
    )


def test_dt_to_utc_rejects_naive_datetime() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        dt_to_utc(datetime(2026, 12, 14, 12, 0))
