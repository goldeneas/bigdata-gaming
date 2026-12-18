// Request and response shapes of the FastAPI backend (src/backend/main.py).
// Keep in sync with src/backend/README.md.

/** Every analytics request may carry the (simulated) time it is computed for. */
export interface NowParam {
  /** ISO 8601 time; omitted = the backend's real current time. */
  now?: string
}

// ---- requests ---------------------------------------------------------------

export interface TaxiPickupsByHourRequest extends NowParam {
  days: number
  /** NYC TLC LocationID, e.g. 132 = JFK Airport. */
  zone?: number
}

export type BusiestPickupZonesRequest = NowParam & ({ days: number } | { hours: number })

export interface FlightsLandingSoonRequest extends NowParam {
  minutes: number
}

export interface FlightsLandedByHourRequest extends NowParam {
  days: number
}

// ---- responses --------------------------------------------------------------

/**
 * One completed UTC hour. `datetime` is the END of the hour, e.g.
 * "2026-12-14T11:59Z" covers 11:00-11:59 UTC.
 */
export interface HourCount {
  datetime: string
  count: number
}

export interface ZonePickups {
  location_id: number
  borough: string
  zone: string
  pickups: number
}

/** A flight from the Kafka `flights` topic (times in epoch milliseconds). */
export interface Flight {
  icao24: string
  callsign: string | null
  dep_airport: string | null
  arr_airport: string | null
  first_seen_ts: number | null
  last_seen_ts: number
  first_seen_utc?: string | null
  last_seen_utc?: string | null
  dep_horiz_dist?: number | null
  dep_vert_dist?: number | null
  arr_horiz_dist?: number | null
  arr_vert_dist?: number | null
  dep_candidates?: number | null
  arr_candidates?: number | null
  /** Departure airport is outside the US (ICAO prefix not K/P). */
  international: boolean
}

export interface FlightsHour {
  /** End of the hour, like HourCount.datetime. */
  datetime: string
  flights: number
  international: number
  domestic: number
}

export interface Health {
  status: string
  redis: string
}

/**
 * One zone of POST /analytics/predicted-demand (branch backend-predicted-demand,
 * not on main yet): predicted pickups for the hour that has just started.
 */
export interface ZoneDemandForecast {
  zone_id: number
  borough: string
  zone: string
  /** Start of the predicted hour, e.g. "2023-01-05T17:00Z". */
  hour_start: string
  predicted: number
  /** Pickups in the hour before (the model's lag_1h input). */
  last_hour: number
}

// ---- not served by the backend yet --------------------------------------------
// Mock mode only (the real client returns null and the UI shows "—").

export interface ForecastQuality {
  model: string
  /** Mean absolute error over the window, in pickups. */
  mae: number
  /** Mean absolute error (in pickups) above which the model should be retrained. */
  retrain_threshold: number
  hours: { datetime: string; forecast: number; actual: number }[]
}

export class ApiError extends Error {
  readonly status: number

  constructor(status: number, message: string) {
    super(message)
    this.name = 'ApiError'
    this.status = status
  }
}
