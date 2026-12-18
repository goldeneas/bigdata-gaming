import { Navigate, RouterProvider, createBrowserRouter } from 'react-router-dom'
import { AppShell } from './layout/AppShell'
import DataCheck from './pages/DataCheck'
import DesignPreview from './pages/DesignPreview'
import Demand from './pages/Demand'
import Home from './pages/Home'
import { Placeholder } from './pages/Placeholders'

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
          { path: 'pickups', element: <Placeholder title="Map · Pickups" step={7} /> },
          { path: 'flights', element: <Placeholder title="Map · Flights" step={7} /> },
        ],
      },
    ],
  },
  {
    path: '/analytics',
    element: <AppShell mode="analytics" />,
    children: [
      { index: true, element: <Navigate to="overview" replace /> },
      { path: 'overview', element: <Placeholder title="Overview" step={8} /> },
      { path: 'pickups-map', element: <Placeholder title="Pickups by zone" step={8} /> },
      { path: 'heat-map', element: <Placeholder title="Weekly rhythm" step={8} /> },
      { path: 'forecast', element: <Placeholder title="Forecast quality" step={8} /> },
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
