// React Query hooks, one per endpoint. Each sends the clock's `now` and puts it
// in the query key, so changing the simulated time refetches everything.
// Refetch intervals follow the backend cache TTLs (src/backend/analytics/services).
import { useQuery } from '@tanstack/react-query'
import { useClock } from '../clock/clockContext'
import { MINUTE_MS } from '../lib/time'
import { api } from './client'

/** Window of busiest-pickup-zones: the last N days or the last N hours. */
export type ZoneWindow = { days: number } | { hours: number }

const PICKUPS_TTL = 10 * MINUTE_MS // taxi-pickups-by-hour, busiest-pickup-zones, flights-landed-by-hour
const FLIGHTS_SOON_TTL = MINUTE_MS // flights-landing-soon

const polling = (ttl: number) => ({ staleTime: ttl, refetchInterval: ttl })

/** Backend + Redis health, polled every minute (no retries: a failure should show at once). */
export function useHealth() {
  return useQuery({
    queryKey: ['health'],
    queryFn: ({ signal }) => api.health(signal),
    ...polling(MINUTE_MS),
    retry: false,
  })
}

/** Pickups per completed UTC hour over the last `days` days (optionally one zone). */
export function useTaxiPickupsByHour(days: number, zone?: number, enabled = true) {
  const { nowParam } = useClock()
  return useQuery({
    queryKey: ['taxi-pickups-by-hour', days, zone ?? null, nowParam ?? null],
    queryFn: ({ signal }) => api.taxiPickupsByHour({ days, zone, now: nowParam }, signal),
    ...polling(PICKUPS_TTL),
    enabled,
  })
}

/** Pickups per NYC zone (all 262, busiest first) over the window. */
export function useBusiestPickupZones(window: ZoneWindow, enabled = true) {
  const { nowParam } = useClock()
  return useQuery({
    queryKey: ['busiest-pickup-zones', window, nowParam ?? null],
    queryFn: ({ signal }) => api.busiestPickupZones({ ...window, now: nowParam }, signal),
    ...polling(PICKUPS_TTL),
    enabled,
  })
}

/** Flights landing at JFK in the next `minutes`, soonest first. */
export function useFlightsLandingSoon(minutes: number) {
  const { nowParam } = useClock()
  return useQuery({
    queryKey: ['flights-landing-soon', minutes, nowParam ?? null],
    queryFn: ({ signal }) => api.flightsLandingSoon({ minutes, now: nowParam }, signal),
    ...polling(FLIGHTS_SOON_TTL),
  })
}

/** Flights that landed per completed UTC hour over the last `days` days. */
export function useFlightsLandedByHour(days: number) {
  const { nowParam } = useClock()
  return useQuery({
    queryKey: ['flights-landed-by-hour', days, nowParam ?? null],
    queryFn: ({ signal }) => api.flightsLandedByHour({ days, now: nowParam }, signal),
    ...polling(PICKUPS_TTL),
  })
}

/** Predicted pickups per zone for the current hour; `data` is null when the backend has no model endpoint. */
export function usePredictedDemand(enabled = true) {
  const { nowParam } = useClock()
  return useQuery({
    queryKey: ['predicted-demand', nowParam ?? null],
    queryFn: ({ signal }) => api.predictedDemand({ now: nowParam }, signal),
    ...polling(PICKUPS_TTL),
    enabled,
  })
}

/** Longest period the backend compares forecasts for. */
export const FORECAST_MAX_DAYS = 30

/** Forecast vs actual over the last `days` days (30 at most). `data` is null without hours to compare. */
export function useForecastQuality(period: number) {
  const days = Math.min(period, FORECAST_MAX_DAYS)
  const { nowParam } = useClock()
  return useQuery({
    queryKey: ['forecast-quality', days, nowParam ?? null],
    queryFn: ({ signal }) => api.forecastQuality({ days, now: nowParam }, signal),
    ...polling(PICKUPS_TTL),
  })
}
