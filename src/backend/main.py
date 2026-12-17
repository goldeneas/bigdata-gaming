from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, AsyncIterator, Optional

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field, field_validator, model_validator
from redis.exceptions import RedisError

from .analytics import AnalyticsExecutor
from .analytics.services.busiest_pickup_zones import BusiestPickupZones
from .analytics.services.flights_landed_by_hour import FlightsLandedByHour
from .analytics.services.flights_landing_soon import FlightsLandingSoon
from .analytics.services.taxi_pickups_by_hour import TaxiPickupsByHour
from .analytics.zones import TAXI_ZONES
from .cache import RedisCache
from .config import get_settings
from .spark import SparkService


logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    app.state.cache = RedisCache(settings)
    app.state.spark = SparkService(settings)
    app.state.analytics = AnalyticsExecutor(app.state.cache, app.state.spark)
    yield
    app.state.spark.stop()
    app.state.cache.close()


app = FastAPI(
    title="Big Data Gaming Backend",
    version="0.1.0",
    lifespan=lifespan,
)


class AnalyticsRequest(BaseModel):
    # The moment the analytics are computed for. The stream replays past data,
    # so the frontend sends the simulated time; omitted = the real current time.
    now: Optional[datetime] = None


class TaxiPickupsByHourRequest(AnalyticsRequest):
    days: int = Field(ge=1)
    # Optional NYC TLC LocationID (JFK Airport = 132) to count only that zone.
    zone: Optional[int] = Field(default=None, ge=1)

    @field_validator("zone")
    @classmethod
    def known_zone(cls, zone: Optional[int]) -> Optional[int]:
        if zone is not None and zone not in TAXI_ZONES:
            raise ValueError(f"unknown taxi zone {zone}")
        return zone


class BusiestPickupZonesRequest(AnalyticsRequest):
    days: Optional[int] = Field(default=None, ge=1)
    hours: Optional[int] = Field(default=None, ge=1)

    @model_validator(mode="after")
    def one_window(self) -> "BusiestPickupZonesRequest":
        if (self.days is None) == (self.hours is None):
            raise ValueError("give exactly one of days or hours")
        return self


class FlightsLandingSoonRequest(AnalyticsRequest):
    minutes: int = Field(ge=1)


class FlightsLandedByHourRequest(AnalyticsRequest):
    days: int = Field(ge=1)


@app.get("/health")
def health(request: Request) -> dict[str, str]:
    cache: RedisCache = request.app.state.cache
    try:
        cache.ping()
    except RedisError as error:
        logger.exception("Redis health check failed")
        raise HTTPException(status_code=503, detail="Redis is unavailable") from error
    return {"status": "ok", "redis": "ok"}


@app.post("/analytics/taxi-pickups-by-hour")
def taxi_pickups_by_hour(
    request: Request,
    payload: TaxiPickupsByHourRequest,
) -> list[dict[str, Any]]:
    return request.app.state.analytics.get(
        TaxiPickupsByHour(payload.days, now=payload.now, zone=payload.zone)
    )


@app.post("/analytics/busiest-pickup-zones")
def busiest_pickup_zones(
    request: Request,
    payload: BusiestPickupZonesRequest,
) -> list[dict[str, Any]]:
    return request.app.state.analytics.get(
        BusiestPickupZones(payload.days, now=payload.now, hours=payload.hours)
    )


@app.post("/analytics/flights-landing-soon")
def flights_landing_soon(
    request: Request,
    payload: FlightsLandingSoonRequest,
) -> list[dict[str, Any]]:
    return request.app.state.analytics.get(
        FlightsLandingSoon(payload.minutes, now=payload.now)
    )


@app.post("/analytics/flights-landed-by-hour")
def flights_landed_by_hour(
    request: Request,
    payload: FlightsLandedByHourRequest,
) -> list[dict[str, Any]]:
    return request.app.state.analytics.get(
        FlightsLandedByHour(payload.days, now=payload.now)
    )
