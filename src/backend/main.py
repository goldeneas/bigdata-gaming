"""FastAPI app: /health plus one POST endpoint per analytics service.

Each endpoint validates its body (request.py), builds the matching
AnalyticsService and hands it to the AnalyticsExecutor, which returns the
Redis-cached result or runs the Spark job. The frontend reaches these routes
under /api (Vite proxy in dev, nginx in production).
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

from fastapi import FastAPI, HTTPException, Request
from redis.exceptions import RedisError

from .analytics import AnalyticsExecutor
from .analytics.services.busiest_pickup_zones import BusiestPickupZones
from .analytics.services.flights_landed_by_hour import FlightsLandedByHour
from .analytics.services.flights_landing_soon import FlightsLandingSoon
from .analytics.services.forecast_quality import ForecastQuality
from .analytics.services.taxi_pickups_by_hour import TaxiPickupsByHour
from .analytics.services.predicted_demand import PredictedDemand
from .cache import RedisCache
from .config import get_settings
from .request import (
    BusiestPickupZonesRequest,
    FlightsLandedByHourRequest,
    FlightsLandingSoonRequest,
    ForecastQualityRequest,
    TaxiPickupsByHourRequest,
    PredictedDemandRequest,
)
from .spark import SparkService


logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Create the shared Redis client, Spark service and executor for the
    app's lifetime (Spark itself starts lazily) and close them on shutdown."""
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


@app.get("/health")
def health(request: Request) -> dict[str, str]:
    """Liveness check: 200 when Redis answers, 503 otherwise (Spark is not touched)."""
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
    """Pickups per completed UTC hour (city-wide or one zone); used by the
    Demand page and the Analytics overview/heat map."""
    return request.app.state.analytics.get(
        TaxiPickupsByHour(
            payload.days,
            now=payload.reference_time(),
            zone=payload.zone,
        )
    )


@app.post("/analytics/busiest-pickup-zones")
def busiest_pickup_zones(
    request: Request,
    payload: BusiestPickupZonesRequest,
) -> list[dict[str, Any]]:
    """Pickups per NYC zone, busiest first; feeds the zone maps."""
    return request.app.state.analytics.get(
        BusiestPickupZones(
            payload.days,
            payload.hours,
            now=payload.reference_time(),
        )
    )


@app.post("/analytics/flights-landing-soon")
def flights_landing_soon(
    request: Request,
    payload: FlightsLandingSoonRequest,
) -> list[dict[str, Any]]:
    """Flights landing at JFK in the next ``minutes`` (Kafka stream); feeds
    the Home line, the flights map and the flight alert."""
    return request.app.state.analytics.get(
            FlightsLandingSoon(
                payload.minutes,
                now=payload.reference_time(),
            )
        )


@app.post("/analytics/predicted-demand")
def predicted_demand(
    request: Request,
    payload: PredictedDemandRequest,
) -> list[dict[str, Any]]:
    return request.app.state.analytics.get(
        PredictedDemand(
            now=payload.reference_time(),
        )
    )


@app.post("/analytics/forecast-quality")
def forecast_quality(
    request: Request,
    payload: ForecastQualityRequest,
) -> dict[str, Any]:
    """The model's forecasts for past hours against the actual JFK pickups;
    used by the Analytics forecast page."""
    return request.app.state.analytics.get(
        ForecastQuality(
            payload.days,
            now=payload.reference_time(),
        )
    )


@app.post("/analytics/flights-landed-by-hour")
def flights_landed_by_hour(
    request: Request,
    payload: FlightsLandedByHourRequest,
) -> list[dict[str, Any]]:
    """Landings per completed UTC hour (HBase history); used by the
    Analytics overview to compare landings with pickups."""
    return request.app.state.analytics.get(
        FlightsLandedByHour(
            payload.days,
            now=payload.reference_time(),
        )
    )
