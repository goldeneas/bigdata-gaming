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

Every analytics request also accepts an optional `now`, an ISO 8601 time such as `"2023-01-05T10:30:00Z"` (a time without an offset is read as UTC). The analytics are computed as if it were that moment. The streaming job replays past data, so the frontend sends the simulated time here. When `now` is omitted, the real current time is used. `now` is part of the cache key through the hour (or minute) it falls in.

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
  {"datetime": "2026-12-14T00:59Z", "count": 0},
  {"datetime": "2026-12-14T01:59Z", "count": 2}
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
  {"location_id": 132, "borough": "Queens", "zone": "JFK Airport", "pickups": 120},
  {"location_id": 43, "borough": "Manhattan", "zone": "Central Park", "pickups": 95}
]
```

### `POST /analytics/flights-landing-soon`

Returns flights whose `last_seen_ts` falls within `minutes` after the current time. The data is read from the Kafka `flights` topic. Results are sorted by landing time and then `icao24`.

Each flight also gets an `international` flag (see [International flights](#international-flights)). The data has no passenger numbers or aircraft types.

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
    "arr_candidates": 1,
    "international": true
  }
]
```

### `POST /analytics/flights-landed-by-hour`

Returns the flights that landed at JFK in each of the last `days × 24` completed UTC hours, read from the HBase `flights` table (written by the Kafka Connect sink). Each entry is labeled with the end of its hour; hours without landings are included with zeros. See [International flights](#international-flights) for the `international`/`domestic` split.

Request:

```json
{
  "days": 7
}
```

Response (example truncated):

```json
[
  {"datetime": "2026-12-14T11:59Z", "flights": 3, "international": 1, "domestic": 2}
]
```

### International flights

A flight is **international** when its departure airport's ICAO code is known and does not start with `K` (contiguous US) or `P` (Alaska, Hawaii, US Pacific territories). Flights with an unknown departure airport count as domestic. The logic is in `analytics/flights.py`.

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
