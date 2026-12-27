"""Time helpers. All analytics work in UTC."""

from __future__ import annotations

from datetime import datetime, timezone


def dt_to_utc(dt: datetime) -> datetime:
    """Convert an aware datetime to UTC; naive datetimes are rejected because
    their zone would be a guess."""
    if dt.tzinfo is None:
        raise ValueError("datetime must be timezone-aware")
    return dt.astimezone(timezone.utc)
