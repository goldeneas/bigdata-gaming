// Thin typed client for the FastAPI backend. In mock mode the same calls are
// answered by ./mock.ts, a separate chunk that is only downloaded in mock mode.
import { API_BASE, USE_MOCKS } from '../config'
import {
  ApiError,
  type BusiestPickupZonesRequest,
  type Flight,
  type FlightsHour,
  type FlightsLandedByHourRequest,
  type FlightsLandingSoonRequest,
  type ForecastQuality,
  type Health,
  type HourCount,
  type TaxiPickupsByHourRequest,
  type ZoneDemandForecast,
  type ZonePickups,
} from './types'

export { ApiError }

/** FastAPI puts the reason in `detail` (a string, or a list of validation errors). */
async function errorMessage(response: Response): Promise<string> {
  try {
    const body = await response.json()
    if (typeof body?.detail === 'string') return body.detail
    if (Array.isArray(body?.detail)) {
      return body.detail.map((item: { msg?: string }) => item.msg ?? '').join('; ')
    }
  } catch {
    // not JSON
  }
  return response.statusText || `HTTP ${response.status}`
}

/**
 * One API call: in mock mode answered by ./mock.ts, otherwise fetched from
 * API_BASE. Non-2xx responses throw ApiError with the backend's message.
 */
async function request<T>(
  method: 'GET' | 'POST',
  path: string,
  body: unknown,
  signal?: AbortSignal,
): Promise<T> {
  if (USE_MOCKS) {
    const { mockRequest } = await import('./mock')
    return mockRequest(path, body, signal) as Promise<T>
  }

  const response = await fetch(`${API_BASE}${path}`, {
    method,
    headers: body === undefined ? undefined : { 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
    signal,
  })
  if (!response.ok) {
    throw new ApiError(response.status, await errorMessage(response))
  }
  return (await response.json()) as T
}

const post = <T>(path: string, body: unknown, signal?: AbortSignal) =>
  request<T>('POST', path, body, signal)

export const api = {
  health: (signal?: AbortSignal) => request<Health>('GET', '/health', undefined, signal),

  taxiPickupsByHour: (body: TaxiPickupsByHourRequest, signal?: AbortSignal) =>
    post<HourCount[]>('/analytics/taxi-pickups-by-hour', body, signal),

  busiestPickupZones: (body: BusiestPickupZonesRequest, signal?: AbortSignal) =>
    post<ZonePickups[]>('/analytics/busiest-pickup-zones', body, signal),

  flightsLandingSoon: (body: FlightsLandingSoonRequest, signal?: AbortSignal) =>
    post<Flight[]>('/analytics/flights-landing-soon', body, signal),

  flightsLandedByHour: (body: FlightsLandedByHourRequest, signal?: AbortSignal) =>
    post<FlightsHour[]>('/analytics/flights-landed-by-hour', body, signal),

  /**
   * Predicted pickups per zone for the current hour. The endpoint is not on
   * main yet: a 404 (or 405) means "no forecast available" and resolves to null.
   */
  predictedDemand: async (body: { now?: string }, signal?: AbortSignal) => {
    try {
      return await post<ZoneDemandForecast[]>('/analytics/predicted-demand', body, signal)
    } catch (error) {
      if (error instanceof ApiError && (error.status === 404 || error.status === 405)) return null
      throw error
    }
  },

  /** Forecast vs actual at JFK; null when the period has no hours to compare. */
  forecastQuality: async (
    body: { days: number; now?: string },
    signal?: AbortSignal,
  ): Promise<ForecastQuality | null> => {
    const quality = await post<ForecastQuality>('/analytics/forecast-quality', body, signal)
    return quality.hours.length ? quality : null
  },
}
