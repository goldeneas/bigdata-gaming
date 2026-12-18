from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from pydantic import AwareDatetime, BaseModel, Field, field_validator, model_validator

from .analytics.time_utils import dt_to_utc
from .analytics.zones import TAXI_ZONES


class ReferenceTimeRequest(BaseModel):
    now: Optional[AwareDatetime] = Field(
        default=None,
        description=(
            "Reference time for this request as an ISO 8601 datetime with a "
            "timezone offset. Defaults to the current server time."
        ),
    )

    def reference_time(self) -> datetime:
        if self.now is None:
            dt = datetime.now(timezone.utc)
            return dt_to_utc(dt)
        return dt_to_utc(self.now)


class TaxiPickupsByHourRequest(ReferenceTimeRequest):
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
    days: Optional[int] = Field(default=None, ge=1)
    hours: Optional[int] = Field(default=None, ge=1)

    @model_validator(mode="after")
    def one_window(self) -> "BusiestPickupZonesRequest":
        if (self.days is None) == (self.hours is None):
            raise ValueError("give exactly one of days or hours")
        return self


class FlightsLandingSoonRequest(ReferenceTimeRequest):
    minutes: int = Field(ge=1)


class FlightsLandedByHourRequest(ReferenceTimeRequest):
    days: int = Field(ge=1)
