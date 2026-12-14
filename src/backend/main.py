from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, HTTPException, Request
from redis.exceptions import RedisError

from .analytics import AnalyticsExecutor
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


@app.get("/health")
def health(request: Request) -> dict[str, str]:
    cache: RedisCache = request.app.state.cache
    try:
        cache.ping()
    except RedisError as error:
        logger.exception("Redis health check failed")
        raise HTTPException(status_code=503, detail="Redis is unavailable") from error
    return {"status": "ok", "redis": "ok"}
