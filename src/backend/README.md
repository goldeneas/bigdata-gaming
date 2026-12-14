# Backend

FastAPI service that computes analytics over HBase with PySpark and caches the results in Redis.

## How it works

```text
Request
  → AnalyticsExecutor
      → Redis hit? return cached result
      → Spark job on Redis miss
          → HBase table read via read_hbase
          → Spark SQL query
          → collect results
      → store JSON in Redis with TTL
  → response
```

## Add an analytics service

```python
from typing import Any

from src.backend.analytics import AnalyticsService
from src.backend.analytics.hbase import HBaseTable, read_hbase

TAXIS = HBaseTable(
    name="taxis",
    column_family="taxis",
    columns={"pu_zone": "INT", "fare": "DOUBLE"},
)


class TaxiZoneStats(AnalyticsService[list[dict[str, Any]]]):
    name = "taxi-zone-stats"
    cache_ttl_seconds = 3600

    def compute(self, spark):
        rides = read_hbase(spark, TAXIS, ["pu_zone", "fare"])
        rides.createOrReplaceTempView("taxi_zone_stats_source")

        rows = spark.sql(
            """
            SELECT pu_zone, COUNT(*) AS trips, ROUND(SUM(fare), 2) AS revenue
            FROM taxi_zone_stats_source
            WHERE row_key >= '2015-01-01' AND row_key < '2015-02-01'
            GROUP BY pu_zone
            ORDER BY trips DESC
            """
        ).collect()

        return [row.asDict() for row in rows]
```

Expose it through a route:

```python
from fastapi import Request

@app.get("/analytics/taxi-zone-stats")
def taxi_zone_stats(request: Request):
    return request.app.state.analytics.get(TaxiZoneStats())
```

HBase column types use Spark SQL names (`INT`, `BIGINT`, `DOUBLE`, `STRING`). Results must be JSON-serializable.

## Run

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r src/backend/requirements.txt
uvicorn src.backend.main:app --reload
```

## Test

```bash
pip install -r src/backend/requirements-dev.txt
python -m pytest
```

The tests drive the FastAPI routes through `TestClient` and run the analytics
queries on a local Spark session. HBase reads are replaced with in-memory
DataFrames and Redis with an in-memory cache, so the tests do not need the
cluster. PySpark 3.5 requires Java 8, 11, or 17.
