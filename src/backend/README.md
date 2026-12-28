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

## Services at a glance

Each endpoint is one `AnalyticsService` in `analytics/services/`. History comes
from HBase; only "right now" data (flights about to land) is read from Kafka.

| Endpoint                 | Answers                                                                     | Reads           | Cached | Used by (frontend)                                                              |
| ------------------------ | --------------------------------------------------------------------------- | --------------- | ------ | ------------------------------------------------------------------------------- |
| `taxi-pickups-by-hour`   | How many taxi pickups happened in each past hour, city-wide or in one zone? | HBase `taxis`   | 10 min | Demand heat map + "last hour" (JFK), Analytics overview and weekly rhythm (JFK) |
| `busiest-pickup-zones`   | How many pickups did each NYC zone have in the last N hours or days?        | HBase `taxis`   | 10 min | Taxi mode map (Live = last hour, Past = 7 days), Analytics pickups map          |
| `flights-landing-soon`   | Which flights land at JFK in the next N minutes?                            | Kafka `flights` | 1 min  | Home "next hour", Taxi mode flights tab and flight alert, Demand flight count   |
| `flights-landed-by-hour` | How many flights landed at JFK in each past hour?                           | HBase `flights` | 10 min | Analytics overview (landings vs pickups, pickup delay)                          |
| `predicted-demand`       | How many pickups will each zone have in the hour that has just started?     | HBase `taxis` + model on HDFS | 10 min| Demand "FORECAST" box (JFK)                                           |
| `forecast-quality`       | How close were the model's forecasts to the actual JFK pickups?             | HBase `taxis` + model on HDFS | 10 min| Analytics forecast page, "Forecast error" tile, Demand "usually right within" |

All windows are counted back from `now` (see below), in **completed** UTC hours:
the hour in progress is never included, so an hour's count does not change once
it is shown.

### Added for the frontend

These were added on top of the original three endpoints. They only add
options, a field and an endpoint; existing requests behave as before.

- **`zone` on `taxi-pickups-by-hour`.** The original endpoint counts the whole
  city. The dashboard is about the JFK taxi rank, so it asks for `zone: 132`
  and gets JFK-only hourly counts. Without `zone` nothing changes.
- **`hours` and `location_id` on `busiest-pickup-zones`.** `hours: 1` gives
  the "Live" map (the last completed hour) without a whole day of data.
  `location_id` is the TLC zone id, which the map needs to colour each zone
  shape. Zone names are not unique (e.g. "Corona" appears twice), so names
  cannot be used for this.
- **New `flights-landed-by-hour`.** The hourly history of landings, the flight
  counterpart of `taxi-pickups-by-hour`. The Analytics overview puts the two
  series side by side and estimates how long after a landing the pickups
  follow.

## Models

Every analytics request body accepts an optional `now` field: an ISO 8601
datetime with a timezone offset, used as the reference time for the request
instead of the server's current time. Omit it to use the current UTC time.
Datetimes without a timezone offset are rejected.

For example:

```json
{
  "days": 7,
  "now": "2026-12-14T12:00:00Z"
}
```

### `POST /analytics/taxi-pickups-by-hour`

Returns pickup counts for each of the last `days × 24` completed UTC hours. Each entry is labeled with the end of its hour. Hours without pickups are included with a count of `0`.

`zone` is optional: a NYC TLC LocationID (`132` = JFK Airport) to count only pickups in that zone. Unknown zones are rejected with `422`.

Request:

```json
{
  "days": 7,
  "zone": 132
}
```

Response (example truncated):

```json
[
  { "datetime": "2026-12-14T00:59Z", "count": 0 },
  { "datetime": "2026-12-14T01:59Z", "count": 2 }
]
```

### `POST /analytics/busiest-pickup-zones`

Returns pickup counts per NYC TLC zone for the last `days × 24` completed UTC hours, or for the last `hours` completed UTC hours. Give exactly one of `days` and `hours`. Each entry includes the zone's TLC LocationID and borough. Zones are sorted by pickups descending, and all 262 NYC zones are included, including zero-count zones.

Request (`{"hours": 1}` for the last completed hour):

```json
{
  "days": 3
}
```

Response (example truncated):

```json
[
  {
    "location_id": 132,
    "borough": "Queens",
    "zone": "JFK Airport",
    "pickups": 120
  },
  {
    "location_id": 43,
    "borough": "Manhattan",
    "zone": "Central Park",
    "pickups": 95
  }
]
```

### `POST /analytics/flights-landing-soon`

Returns flights whose `last_seen_ts` falls within `minutes` after the reference time. The data is read from the Kafka `flights` topic. Results are sorted by landing time and then `icao24`.

The data has no passenger numbers or aircraft types.

Request:

```json
{
  "minutes": 120
}
```

Response:

```json
[
  {
    "icao24": "a1b2c3",
    "callsign": "DAL9889",
    "dep_airport": "EGLL",
    "arr_airport": "KJFK",
    "first_seen_ts": 1797357600000,
    "last_seen_ts": 1797359700000,
    "first_seen_utc": "2026-12-15T18:00:00Z",
    "last_seen_utc": "2026-12-15T18:35:00Z",
    "dep_horiz_dist": 1825,
    "dep_vert_dist": 116,
    "arr_horiz_dist": 1914,
    "arr_vert_dist": 102,
    "dep_candidates": 1,
    "arr_candidates": 1
  }
]
```

### `POST /analytics/flights-landed-by-hour`

Returns the flights that landed at JFK in each of the last `days × 24` completed UTC hours, read from the HBase `flights` table (written by the `kafka2hbase-flights` consumer). A flight's landing time is its `last_seen_ts`; the table's row key starts with that time, so the window is a plain row-key range. Each entry is labeled with the end of its hour; hours without landings are included with zeros, so a `days: 7` request always returns 168 entries.

Request:

```json
{
  "days": 7
}
```

Response (example truncated):

```json
[
  {
    "datetime": "2026-12-14T11:59Z",
    "flights": 3
  }
]
```

### `POST /analytics/forecast-quality`

Runs the demand model again for each of the last `days × 24` completed hours (at most 30 days) at JFK, using only what was known when that hour started, and compares it with the actual pickups. `mae` is the mean absolute error in pickups per hour. Hours are left out when they, or the hours the model needs (one hour and one day earlier), have no records; without any hours `mae` is `null`. The result is cached in Redis for 10 minutes.

Request:

```json
{
  "days": 7
}
```

Response:

```json
{
  "model": "XGBoost",
  "mae": 24.1,
  "hours": [
    { "datetime": "2026-12-15T11:59Z", "forecast": 88.4, "actual": 95 }
  ]
}
```

### `POST /analytics/predicted-demand`

Returns predicted taxi pickup counts for the current hour (the hour that has just started) for all 262 NYC TLC zones, using the trained XGBoost model (`taxi_demand_xgb_v2`) and training-time zone averages (`taxi_demand_xgb_zone_avg`) from HDFS along with recent pickup counts from HBase. Zones are sorted by `predicted` descending.

The active model and HDFS paths are configured via `DEMAND_MODEL` (`"xgb"` or `"rf"`), `XGB_MODEL_PATH`, `XGB_ZONE_AVG_PATH`, and `RF_MODEL_PATH`.

Request:

```json
{
  "now": "2019-03-05T22:00:00Z"
}
```

Response (example truncated):

```json
[
  {
    "zone_id": 237,
    "borough": "Manhattan",
    "zone": "Upper East Side South",
    "hour_start": "2019-03-05T22:00Z",
    "predicted": 882.6,
    "last_hour": 780
  },
  {
    "zone_id": 236,
    "borough": "Manhattan",
    "zone": "Upper East Side North",
    "hour_start": "2019-03-05T22:00Z",
    "predicted": 874.1,
    "last_hour": 806
  }
]
```

## Run

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r src/backend/requirements.txt
uvicorn src.backend.main:app --reload
```

## Deploy

The service runs as a Kubernetes Deployment and reads its settings from the
`backend-config` ConfigMap in `config/backend/`. The backend connects to the
unauthenticated Redis cache without credentials.

The GitHub Actions workflow in `.github/workflows/backend.yml` runs the tests
and, on pushes to `main` and manual dispatches, builds and pushes the image to
GHCR as `ghcr.io/goldeneas/bigdata-gaming/backend:latest` plus a
`sha-<commit>` tag. The Deployment uses the `latest` tag. If the GHCR package
is private, make it public or add an `imagePullSecret` to the Deployment.

Apply the manifests (the whole stack, including Redis and the backend, can also
be applied with `kubectl apply -k config` from the repository root):

```bash
kubectl apply -f config/backend/backend-config.yaml
kubectl apply -f config/backend/backend.yaml
kubectl port-forward svc/backend 8000:8000
```

To test a local change before it is pushed to `main`, build the image and load
it into the cluster:

```bash
docker build -f src/backend/Dockerfile -t ghcr.io/goldeneas/bigdata-gaming/backend:latest .
kind load docker-image ghcr.io/goldeneas/bigdata-gaming/backend:latest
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
