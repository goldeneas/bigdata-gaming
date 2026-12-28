"""Request bodies of the analytics endpoints (validated by FastAPI/pydantic).

Invalid bodies are rejected with 422 before any Spark work happens. The
frontend mirrors these shapes in frontend/src/api/types.ts.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from pydantic import AwareDatetime, BaseModel, Field, field_validator, model_validator

from .analytics.time_utils import dt_to_utc
from .analytics.zones import TAXI_ZONES


class ReferenceTimeRequest(BaseModel):
    """Base of every analytics request: an optional simulated ``now``.

    The datasets are from 2023, so the dashboard's "Replay" clock sends a
    past time here and every window ("last 7 days", "next 60 minutes") is
    computed relative to it instead of the server clock. ``AwareDatetime``
    rejects times without a UTC offset.
    """

    now: Optional[AwareDatetime] = Field(
        default=None,
        description=(
            "Reference time for this request as an ISO 8601 datetime with a "
            "timezone offset. Defaults to the current server time."
        ),
    )

    def reference_time(self) -> datetime:
        """``now`` (or the current time) converted to UTC."""
        if self.now is None:
            dt = datetime.now(timezone.utc)
            return dt_to_utc(dt)
        return dt_to_utc(self.now)


class TaxiPickupsByHourRequest(ReferenceTimeRequest):
    """Body of POST /analytics/taxi-pickups-by-hour."""

    days: int = Field(ge=1)
    # Optional NYC TLC LocationID (JFK Airport = 132) to count only that zone.
    zone: Optional[int] = Field(default=None, ge=1)

    @field_validator("zone")
    @classmethod
    def known_zone(cls, zone: Optional[int]) -> Optional[int]:
        if zone is not None and zone not in TAXI_ZONES:
            raise ValueError(f"unknown taxi zone {zone}")
        return zone


class BusiestPickupZonesRequest(ReferenceTimeRequest):
    """Body of POST /analytics/busiest-pickup-zones: exactly one of ``days``
    or ``hours`` (the map's "Live" view asks for ``hours=1``)."""

    days: Optional[int] = Field(default=None, ge=1)
    hours: Optional[int] = Field(default=None, ge=1)

    @model_validator(mode="after")
    def one_window(self) -> "BusiestPickupZonesRequest":
        if (self.days is None) == (self.hours is None):
            raise ValueError("give exactly one of days or hours")
        return self


class FlightsLandingSoonRequest(ReferenceTimeRequest):
    """Body of POST /analytics/flights-landing-soon (look-ahead in minutes)."""

    minutes: int = Field(ge=1)


class FlightsLandedByHourRequest(ReferenceTimeRequest):
    """Body of POST /analytics/flights-landed-by-hour."""

    days: int = Field(ge=1)


class PredictedDemandRequest(ReferenceTimeRequest):
    """Body of POST /analytics/predicted-demand."""


class ForecastQualityRequest(ReferenceTimeRequest):
    """Body of POST /analytics/forecast-quality. At most 30 days: every taxi
    trip of the period is read, about 1.5 seconds per day."""

    days: int = Field(ge=1, le=30)
