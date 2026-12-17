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
  type PickupForecast,
  type TaxiPickupsByHourRequest,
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
   * No backend endpoint yet (the prediction is owned by another team member).
   * Resolves to null outside mock mode; wire the real call in here when it exists.
   */
  pickupForecast: async (
    body: { now?: string },
    signal?: AbortSignal,
  ): Promise<PickupForecast | null> =>
    USE_MOCKS ? post<PickupForecast>('/mock/pickup-forecast', body, signal) : null,

  /** Same as pickupForecast: mock mode only for now. */
  forecastQuality: async (
    body: { days: number; now?: string },
    signal?: AbortSignal,
  ): Promise<ForecastQuality | null> =>
    USE_MOCKS ? post<ForecastQuality>('/mock/forecast-quality', body, signal) : null,
}
