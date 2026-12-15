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

## Models

### `POST /analytics/taxi-pickups-by-hour`

Returns pickup counts for each of the last `days × 24` completed UTC hours. Each entry is labeled with the end of its hour. Hours without pickups are included with a count of `0`.

Request:

```json
{
  "days": 7
}
```

Response (example truncated):

```json
[
  {"datetime": "2026-12-14T00:59Z", "count": 0},
  {"datetime": "2026-12-14T01:59Z", "count": 2}
]
```

### `POST /analytics/busiest-pickup-zones`

Returns pickup counts per NYC TLC zone for the last `days × 24` completed UTC hours. Each entry includes the zone's borough. Zones are sorted by pickups descending, and all 262 NYC zones are included, including zero-count zones.

Request:

```json
{
  "days": 3
}
```

Response (example truncated):

```json
[
  {"borough": "Queens", "zone": "JFK Airport", "pickups": 120},
  {"borough": "Manhattan", "zone": "Central Park", "pickups": 95}
]
```

### `POST /analytics/flights-landing-soon`

Returns flights whose `last_seen_ts` falls within `minutes` after the current time. The data is read from the Kafka `flights` topic. Results are sorted by landing time and then `icao24`.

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

## Run

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r src/backend/requirements.txt
uvicorn src.backend.main:app --reload
```

## Deploy

The service runs as a Kubernetes Deployment and reads its settings from the
`backend-config` ConfigMap and the `backend-redis-credentials` Secret in
`config/backend/`.

The GitHub Actions workflow in `.github/workflows/backend.yml` runs the tests
and, on pushes to `main` and manual dispatches, builds and pushes the image to
GHCR as `ghcr.io/goldeneas/bigdata-gaming-backend:latest` plus a
`sha-<commit>` tag. The Deployment uses the `latest` tag. If the GHCR package
is private, make it public or add an `imagePullSecret` to the Deployment.

Apply the manifests:

```bash
kubectl apply -f config/backend/configmap.yaml
kubectl apply -f config/backend/secret.yaml
kubectl apply -f config/backend/deployment.yaml
kubectl port-forward svc/backend 8000:8000
```

To test a local change before it is pushed to `main`, build the image and load
it into the cluster:

```bash
docker build -f src/backend/Dockerfile -t ghcr.io/goldeneas/bigdata-gaming-backend:latest .
kind load docker-image ghcr.io/goldeneas/bigdata-gaming-backend:latest
```

`secret.yaml` is a placeholder with empty Redis credentials. Replace it or
update the Secret with credentials from your secret manager; do not commit
real credentials.

## Test

```bash
pip install -r src/backend/requirements-dev.txt
python -m pytest
```

The tests drive the FastAPI routes through `TestClient` and run the analytics
queries on a local Spark session. HBase reads are replaced with in-memory
DataFrames and Redis with an in-memory cache, so the tests do not need the
cluster. PySpark 3.5 requires Java 8, 11, or 17.
