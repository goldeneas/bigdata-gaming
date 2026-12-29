# JFK taxi dashboard (frontend)

React app for the JFK taxi demand dashboards. It follows the pixel-art design
(row "A · Pixel art" in `JFK taxi dashboards Big Data project.fig`) and reads
all its data from the FastAPI backend in `src/backend`.

| Screen | Route | Backend endpoints |
|---|---|---|
| Home | `/` | flights-landing-soon |
| Taxi mode · Demand | `/taxi/demand` | taxi-pickups-by-hour (JFK, or the zone picked on the map with `?zone=162`), predicted-demand, flights-landing-soon |
| Taxi mode · Map · Pickups | `/taxi/map/pickups` | busiest-pickup-zones (last hour / 7 days), flights-landing-soon (alert) |
| Taxi mode · Map · Flights | `/taxi/map/flights` | flights-landing-soon |
| Analytics · Overview | `/analytics/overview` | taxi-pickups-by-hour (JFK), flights-landed-by-hour |
| Analytics · Pickups map | `/analytics/pickups-map` | busiest-pickup-zones |
| Analytics · Weekly rhythm | `/analytics/heat-map` | taxi-pickups-by-hour (JFK) |
| Analytics · Forecast quality | `/analytics/forecast` | forecast-quality (at most 30 days) |

The analytics pages cover the last 7 or 30 days; longer periods take the backend too long.

## Run it locally

Needs Node 20.19+ (CI uses 24).

```bash
cd frontend
npm install
npm run dev:mock   # fake data, no backend needed: http://localhost:5173
npm run dev        # real backend on http://localhost:8000
```

`npm run dev` sends `/api/*` to the backend through the Vite proxy. The backend
has no CORS setup, so this proxy is required. To use the cluster's backend:

```bash
kubectl port-forward svc/backend 8000:8000
# or point the proxy elsewhere:
BACKEND_URL=http://localhost:9000 npm run dev
```

In development only, two extra pages help with debugging. `/dev/components`
shows every pixel component, and `/dev/data` shows the raw response of every
endpoint. Production builds leave both pages out.

## Time: real or replay

The data comes from 2023, so the backend's real "now" often has nothing in its
windows. The menu's **Clock** setting switches to **Replay**: the app then sends
a simulated time as `now` with every request. Ways to set it, strongest first:

1. a link with `?now=2023-01-05T18:00:00Z`
2. the date and hour picked in the menu, in UTC like the stream's log (kept in localStorage)
3. `VITE_SIM_NOW` at build time
4. real time

All times on screen are New York local time.

## Checks

```bash
npm run lint
npm run build      # type-check + production build into dist/
```

The `Frontend` GitHub workflow runs both on pull requests that touch `frontend/`.

## Deploy

`frontend/Dockerfile` builds the app and serves it with nginx. nginx forwards
`/api/*` to `BACKEND_URL` (default `http://backend:8000`) and answers `/healthz`.

```bash
docker build -t jfk-frontend frontend
docker build -t jfk-frontend --build-arg VITE_SIM_NOW=2023-01-05T18:00:00Z frontend   # replay by default
docker run -p 8080:80 -e BACKEND_URL=http://host.docker.internal:8000 jfk-frontend
```

When `main` changes, the workflow publishes `ghcr.io/<repo>/frontend`.
`config/frontend/frontend.yaml` runs it in the cluster as the `frontend`
service, port 80. Apply that file on its own: `kubectl apply -k config` would
also register the old Kafka Connect sink, which the `kafka2hbase` consumers
replace.

```bash
kubectl apply -f config/frontend/frontend.yaml
kubectl port-forward svc/frontend 8080:80   # http://localhost:8080
```

## Where things are

```
src/
  api/          types, fetch client, React Query hooks, mock backend (mock.ts)
  clock/        real / replay time sent as `now`
  components/   pixel UI: ui.tsx, controls.tsx, charts.tsx, ZoneMap.tsx, icons
  layout/       AppShell: menu, header, theme toggle, skyline
  pages/        one file per area: Home, Demand, TaxiMap, Analytics (+ dev pages)
  lib/          time, demand levels, theme, analytics period
  data/         taxi zone list and the simplified zone map (GeoJSON)
  styles/       design tokens (Night / Day) and global CSS
```

The zone map comes from the NYC TLC taxi zone shapefile (EWR removed),
simplified with mapshaper. Each zone is drawn as pixels on a canvas.
