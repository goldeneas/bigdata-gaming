// Runtime configuration read from Vite env.
// Mock mode: `npm run dev:mock` (Vite mode "mock") or VITE_USE_MOCKS=1.
export const USE_MOCKS =
  import.meta.env.MODE === 'mock' || import.meta.env.VITE_USE_MOCKS === '1'

// All backend calls go through this prefix; the Vite dev server (and nginx in
// production) proxies it to the FastAPI service.
export const API_BASE = import.meta.env.VITE_API_BASE ?? '/api'

// NYC TLC LocationID of "JFK Airport".
export const JFK_ZONE_ID = 132

// Times are shown in JFK's local time.
export const JFK_TIME_ZONE = 'America/New_York'
