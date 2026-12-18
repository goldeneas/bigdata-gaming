// Routes. Home is standalone; the two dashboards render inside AppShell:
//   /taxi       Taxi mode: demand, map (pickups / flights)
//   /analytics  Analytics: overview, pickups map, heat map, forecast
// Unknown paths go back to Home.
import { Navigate, RouterProvider, createBrowserRouter, type RouteObject } from 'react-router-dom'
import { AppShell } from './layout/AppShell'
import { AnalyticsForecast, AnalyticsHeatMap, AnalyticsOverview, AnalyticsPickupsMap } from './pages/Analytics'
import Demand from './pages/Demand'
import Home from './pages/Home'
import { MapFlights, MapPickups } from './pages/TaxiMap'

// Developer pages (component gallery, raw API data): only in `npm run dev`,
// loaded lazily so a production build leaves them out.
const DEV_ROUTES: RouteObject[] = import.meta.env.DEV
  ? [
      {
        path: '/dev/components',
        element: <AppShell mode="live" />,
        children: [{ index: true, lazy: async () => ({ Component: (await import('./pages/DesignPreview')).default }) }],
      },
      { path: '/dev/data', lazy: async () => ({ Component: (await import('./pages/DataCheck')).default }) },
    ]
  : []

const router = createBrowserRouter([
  { path: '/', element: <Home /> },
  {
    path: '/taxi',
    element: <AppShell mode="live" />,
    children: [
      { index: true, element: <Navigate to="demand" replace /> },
      { path: 'demand', element: <Demand /> },
      {
        path: 'map',
        children: [
          { index: true, element: <Navigate to="pickups" replace /> },
          { path: 'pickups', element: <MapPickups /> },
          { path: 'flights', element: <MapFlights /> },
        ],
      },
    ],
  },
  {
    path: '/analytics',
    element: <AppShell mode="analytics" />,
    children: [
      { index: true, element: <Navigate to="overview" replace /> },
      { path: 'overview', element: <AnalyticsOverview /> },
      { path: 'pickups-map', element: <AnalyticsPickupsMap /> },
      { path: 'heat-map', element: <AnalyticsHeatMap /> },
      { path: 'forecast', element: <AnalyticsForecast /> },
    ],
  },
  ...DEV_ROUTES,
  { path: '*', element: <Navigate to="/" replace /> },
])

export default function App() {
  return <RouterProvider router={router} />
}
