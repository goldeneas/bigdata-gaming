from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from pydantic import AwareDatetime, BaseModel, Field

from .analytics.time_utils import dt_to_utc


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


class BusiestPickupZonesRequest(ReferenceTimeRequest):
    days: int = Field(ge=1)


class FlightsLandingSoonRequest(ReferenceTimeRequest):
    minutes: int = Field(ge=1)

class PredictedDemandRequest(ReferenceTimeRequest):
    pass