import { Navigate, RouterProvider, createBrowserRouter } from 'react-router-dom'
import { AppShell } from './layout/AppShell'
import { AnalyticsForecast, AnalyticsHeatMap, AnalyticsOverview, AnalyticsPickupsMap } from './pages/Analytics'
import DataCheck from './pages/DataCheck'
import DesignPreview from './pages/DesignPreview'
import Demand from './pages/Demand'
import Home from './pages/Home'
import { MapFlights, MapPickups } from './pages/TaxiMap'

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
  // Developer pages, not linked from the dashboards.
  { path: '/dev/components', element: <AppShell mode="live" />, children: [{ index: true, element: <DesignPreview /> }] },
  { path: '/dev/data', element: <DataCheck /> },
  { path: '*', element: <Navigate to="/" replace /> },
])

export default function App() {
  return <RouterProvider router={router} />
}
