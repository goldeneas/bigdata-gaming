from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, Field
from redis.exceptions import RedisError

from .analytics import AnalyticsExecutor
from .analytics.services.busiest_pickup_zones import BusiestPickupZones
from .analytics.services.flights_landing_soon import FlightsLandingSoon
from .analytics.services.taxi_pickups_by_hour import TaxiPickupsByHour
from .analytics.services.predicted_demand import PredictedDemand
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


class TaxiPickupsByHourRequest(BaseModel):
    days: int = Field(ge=1)


class BusiestPickupZonesRequest(BaseModel):
    days: int = Field(ge=1)


class FlightsLandingSoonRequest(BaseModel):
    minutes: int = Field(ge=1)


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
    return request.app.state.analytics.get(TaxiPickupsByHour(payload.days))


@app.post("/analytics/busiest-pickup-zones")
def busiest_pickup_zones(
    request: Request,
    payload: BusiestPickupZonesRequest,
) -> list[dict[str, Any]]:
    return request.app.state.analytics.get(BusiestPickupZones(payload.days))


@app.post("/analytics/flights-landing-soon")
def flights_landing_soon(
    request: Request,
    payload: FlightsLandingSoonRequest,
) -> list[dict[str, Any]]:
    return request.app.state.analytics.get(FlightsLandingSoon(payload.minutes))


@app.post("/analytics/predicted-demand")
def predicted_demand(request: Request) -> list[dict[str, Any]]:
    # TODO: pass now=<simulated time> once we have it figured out 
    return request.app.state.analytics.get(PredictedDemand())
