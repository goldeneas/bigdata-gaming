// Mock backend for `npm run dev:mock`: deterministic, realistic-looking data in
// the same shapes as the FastAPI endpoints. Every value is seeded from its
// timestamp, so the same hour always shows the same numbers.
import { NYC_ZONES } from '../data/zones'
import { DAY_MS, HOUR_MS, MINUTE_MS, floorHour, hourLabel, parseTime } from '../lib/time'
import {
  ApiError,
  type Flight,
  type FlightsHour,
  type ForecastQuality,
  type Health,
  type HourCount,
  type ZoneDemandForecast,
  type ZonePickups,
} from './types'

const JFK = 132
const WEEK_MS = 7 * DAY_MS

// ---- seeded randomness ----------------------------------------------------------

function hash(text: string): number {
  let h = 2166136261 // FNV-1a
  for (let i = 0; i < text.length; i++) {
    h ^= text.charCodeAt(i)
    h = Math.imul(h, 16777619)
  }
  return h >>> 0
}

/** Deterministic number in [0, 1) for a seed string (one mulberry32 step). */
function rand(seed: string): number {
  let t = (hash(seed) + 0x6d2b79f5) >>> 0
  t = Math.imul(t ^ (t >>> 15), t | 1)
  t ^= t + Math.imul(t ^ (t >>> 7), t | 61)
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296
}

const pick = <T>(items: readonly T[], seed: string): T =>
  items[Math.floor(rand(seed) * items.length)]

// ---- demand model -------------------------------------------------------------------

// Pickups at JFK per hour, by New York local hour (evening arrival peak).
const JFK_PROFILE = [
  40, 25, 12, 6, 5, 10, 28, 52, 64, 70, 72, 76, 82, 90, 104, 118, 128, 132, 126, 112, 98, 86, 72, 56,
]
// Flights landing at JFK per hour, by New York local hour.
const FLIGHT_PROFILE = [
  8, 4, 2, 1, 1, 3, 10, 18, 22, 24, 26, 26, 26, 28, 30, 34, 36, 38, 36, 32, 28, 24, 18, 12,
]
// By local weekday, Sunday first.
const WEEKDAY_FACTOR = [1.08, 0.92, 0.88, 0.92, 1.02, 1.12, 1.0]

/** New York local time as a Date whose UTC fields are the local fields (UTC-5, no DST). */
const newYork = (utc: Date) => new Date(utc.getTime() - 5 * HOUR_MS)

function jfkPickups(hourStart: Date): number {
  const local = newYork(hourStart)
  const base = JFK_PROFILE[local.getUTCHours()] * WEEKDAY_FACTOR[local.getUTCDay()]
  return Math.round(base * (0.85 + 0.3 * rand(`jfk:${hourStart.getTime()}`)))
}

function cityPickups(hourStart: Date): number {
  return Math.round(jfkPickups(hourStart) * (22 + 4 * rand(`city:${hourStart.getTime()}`)))
}

function flightsLanded(hourStart: Date): number {
  const local = newYork(hourStart)
  return Math.round(FLIGHT_PROFILE[local.getUTCHours()] * (0.8 + 0.4 * rand(`fl:${hourStart.getTime()}`)))
}

// Zone weights: the busiest zones of the Figma design come first.
const POPULAR_ZONES: Record<number, number> = {
  237: 0.95, // Upper East Side South
  162: 0.9, // Midtown East
  138: 0.86, // LaGuardia Airport
  236: 0.82, // Upper East Side North
  186: 0.76, // Penn Station/Madison Sq West
  48: 0.72, // Clinton East
  249: 0.68, // West Village
  79: 0.64, // East Village
  163: 0.6, // Midtown North
  161: 0.56, // Midtown Center
  230: 0.54, // Times Sq/Theatre District
  142: 0.5, // Lincoln Square East
  170: 0.48, // Murray Hill
  234: 0.46, // Union Sq
  107: 0.44, // Gramercy
  68: 0.42, // East Chelsea
  164: 0.4, // Midtown South
  141: 0.38, // Lenox Hill West
  239: 0.36, // Upper West Side South
  100: 0.34, // Garment District
}

const ZONE_WEIGHTS: ReadonlyMap<number, number> = new Map(
  NYC_ZONES.filter((zone) => zone.id !== JFK).map((zone) => {
    const r = rand(`zone:${zone.id}`)
    const fallback = zone.borough === 'Manhattan' ? 0.05 + 0.2 * r : 0.002 + 0.05 * r
    return [zone.id, POPULAR_ZONES[zone.id] ?? fallback]
  }),
)
const OTHER_WEIGHT_SUM = [...ZONE_WEIGHTS.values()].reduce((sum, weight) => sum + weight, 0)

/** Pickups in one non-JFK zone, as its share of the city's non-JFK pickups. */
function zoneShare(zone: number, cityMinusJfk: number, seed: string): number {
  const weight = ZONE_WEIGHTS.get(zone) ?? 0
  return Math.round((cityMinusJfk * weight * (0.85 + 0.3 * rand(seed))) / OTHER_WEIGHT_SUM)
}

function pickupsInZone(zone: number | undefined, hourStart: Date): number {
  if (zone === undefined) return cityPickups(hourStart)
  if (zone === JFK) return jfkPickups(hourStart)
  const rest = cityPickups(hourStart) - jfkPickups(hourStart)
  return zoneShare(zone, rest, `zh:${zone}:${hourStart.getTime()}`)
}

// ---- endpoint handlers -------------------------------------------------------------

/** Start of the current hour = end (exclusive) of the completed-hours window. */
const windowEnd = (now: Date) => floorHour(now)

function hoursBefore(end: Date, hours: number): Date[] {
  const start = end.getTime() - hours * HOUR_MS
  return Array.from({ length: hours }, (_, i) => new Date(start + i * HOUR_MS))
}

function taxiPickupsByHour(now: Date, days: number, zone?: number): HourCount[] {
  return hoursBefore(windowEnd(now), days * 24).map((hour) => ({
    datetime: hourLabel(hour),
    count: pickupsInZone(zone, hour),
  }))
}

function busiestPickupZones(now: Date, hours: number): ZonePickups[] {
  const end = windowEnd(now)
  let jfk = 0
  let city = 0
  for (const hour of hoursBefore(end, hours)) {
    jfk += jfkPickups(hour)
    city += cityPickups(hour)
  }
  const seed = `zw:${hours}:${end.getTime()}`
  return NYC_ZONES.map((zone) => ({
    location_id: zone.id,
    borough: zone.borough,
    zone: zone.zone,
    pickups: zone.id === JFK ? jfk : zoneShare(zone.id, city - jfk, `${seed}:${zone.id}`),
  })).sort(
    (a, b) =>
      b.pickups - a.pickups ||
      a.zone.toLowerCase().localeCompare(b.zone.toLowerCase()) ||
      a.location_id - b.location_id,
  )
}

function flightsLandedByHour(now: Date, days: number): FlightsHour[] {
  return hoursBefore(windowEnd(now), days * 24).map((hour) => ({ datetime: hourLabel(hour), flights: flightsLanded(hour) }))
}

// Two kinds of route so callsigns, origins and flight times look realistic.
const LONG_HAUL = {
  airlines: ['BAW', 'AFR', 'DLH', 'UAE', 'KLM', 'JAL', 'VIR', 'ICE', 'TAP', 'IBE', 'QTR', 'SWR'],
  airports: ['EGLL', 'LFPG', 'EDDF', 'OMDB', 'EHAM', 'RJTT', 'EGKK', 'BIKF', 'LPPT', 'LEMD', 'OTHH', 'LSZH', 'CYYZ', 'MMMX', 'TJSJ'],
  hours: [6, 14] as const,
}
const SHORT_HAUL = {
  airlines: ['DAL', 'JBU', 'AAL', 'UAL', 'ASA', 'SWA'],
  airports: ['KLAX', 'KSFO', 'KATL', 'KORD', 'KMIA', 'KBOS', 'KSEA', 'KLAS', 'KMCO', 'KDFW', 'PHNL', 'KFLL', 'KDEN', 'KAUS'],
  hours: [1, 6] as const,
}

const SLOT_MS = 10 * MINUTE_MS

/** The flights landing in one 10-minute slot (deterministic per slot). */
function flightsInSlot(slotStart: number): Flight[] {
  const expected = flightsLanded(floorHour(slotStart)) / 6
  const count = Math.floor(expected + rand(`slot:${slotStart}`))
  return Array.from({ length: count }, (_, i) => {
    const seed = `f:${slotStart}:${i}`
    const kind = rand(`${seed}:intl`) < 0.4 ? LONG_HAUL : SHORT_HAUL
    const lastSeen = slotStart + Math.floor(rand(`${seed}:t`) * SLOT_MS)
    const [minHours, maxHours] = kind.hours
    const flightMs = (minHours + (maxHours - minHours) * rand(`${seed}:d`)) * HOUR_MS
    const firstSeen = Math.round(lastSeen - flightMs)
    const icao24 = Math.floor(rand(`${seed}:icao`) * 0xffffff)
      .toString(16)
      .padStart(6, '0')
    return {
      icao24,
      callsign: `${pick(kind.airlines, `${seed}:al`)}${100 + Math.floor(rand(`${seed}:no`) * 8900)}`,
      dep_airport: pick(kind.airports, `${seed}:ap`),
      arr_airport: 'KJFK',
      first_seen_ts: firstSeen,
      last_seen_ts: lastSeen,
      first_seen_utc: new Date(firstSeen).toISOString().replace(/\.\d{3}Z$/, 'Z'),
      last_seen_utc: new Date(lastSeen).toISOString().replace(/\.\d{3}Z$/, 'Z'),
    }
  })
}

function flightsLandingSoon(now: Date, minutes: number): Flight[] {
  const start = now.getTime()
  const end = start + minutes * MINUTE_MS
  const flights: Flight[] = []
  for (let slot = Math.floor(start / SLOT_MS) * SLOT_MS; slot < end; slot += SLOT_MS) {
    for (const flight of flightsInSlot(slot)) {
      // Same rule as the backend: lands in [now, now + minutes), already seen.
      if (
        flight.last_seen_ts >= start &&
        flight.last_seen_ts < end &&
        (flight.first_seen_ts ?? 0) <= start
      ) {
        flights.push(flight)
      }
    }
  }
  return flights.sort((a, b) => a.last_seen_ts - b.last_seen_ts || a.icao24.localeCompare(b.icao24))
}

// A stand-in "model" for the demo only: the average of the same hour in the
// previous 4 weeks. The real prediction is owned by another team member.
const MOCK_MODEL = 'Demo model (mock data)'

function baseline(hourStart: Date, zone: number = JFK): number {
  let sum = 0
  for (let k = 1; k <= 4; k++) sum += pickupsInZone(zone, new Date(hourStart.getTime() - k * WEEK_MS))
  return sum / 4
}

const round1 = (value: number) => Math.round(value * 10) / 10

function forecastPairs(end: Date, hours: number) {
  return hoursBefore(end, hours).map((hour) => ({
    datetime: hourLabel(hour),
    forecast: round1(baseline(hour)),
    actual: jfkPickups(hour),
  }))
}

function meanAbsoluteError(pairs: { forecast: number; actual: number }[]): number {
  if (pairs.length === 0) return 0
  return round1(pairs.reduce((sum, p) => sum + Math.abs(p.forecast - p.actual), 0) / pairs.length)
}

/** Same shape as the backend's predicted-demand: every NYC zone, busiest first. */
function predictedDemand(now: Date): ZoneDemandForecast[] {
  const target = floorHour(now)
  const previous = new Date(target.getTime() - HOUR_MS)
  const hourStart = target.toISOString().slice(0, 16) + 'Z'
  return NYC_ZONES.map((zone) => ({
    zone_id: zone.id,
    borough: zone.borough,
    zone: zone.zone,
    hour_start: hourStart,
    predicted: round1(baseline(target, zone.id)),
    last_hour: pickupsInZone(zone.id, previous),
  })).sort((a, b) => b.predicted - a.predicted || a.zone.toLowerCase().localeCompare(b.zone.toLowerCase()))
}

function forecastQuality(now: Date, days: number): ForecastQuality {
  const hours = forecastPairs(windowEnd(now), days * 24)
  return { model: MOCK_MODEL, mae: meanAbsoluteError(hours), hours }
}

// ---- request router -------------------------------------------------------------------

type Body = Record<string, unknown>

function positiveInt(body: Body, key: string): number {
  const value = body[key]
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1) {
    throw new ApiError(422, `${key} must be an integer >= 1`)
  }
  return value
}

function requestNow(body: Body): Date {
  if (body.now === undefined || body.now === null) return new Date()
  const now = parseTime(String(body.now))
  if (!now) throw new ApiError(422, 'now must be an ISO 8601 time')
  return now
}

const answered = new Set<string>()

/** Like the backend: long periods are slow the first time, repeated requests are quick. */
function delayFor(path: string, body: unknown): number {
  const { days } = (body ?? {}) as Body
  const key = path + JSON.stringify(body)
  if (typeof days !== 'number' || answered.has(key)) return 150 + Math.random() * 250
  answered.add(key)
  return Math.min(5000, 1500 + days * 60)
}

function delay(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = window.setTimeout(resolve, ms)
    signal?.addEventListener('abort', () => {
      window.clearTimeout(timer)
      reject(new DOMException('Aborted', 'AbortError'))
    })
  })
}

/** Answers a request like the backend would (after a fake delay), or throws ApiError. */
export async function mockRequest(
  path: string,
  rawBody: unknown,
  signal?: AbortSignal,
): Promise<unknown> {
  await delay(delayFor(path, rawBody), signal)
  const body = (rawBody ?? {}) as Body

  switch (path) {
    case '/health':
      return { status: 'ok', redis: 'ok' } satisfies Health

    case '/analytics/taxi-pickups-by-hour': {
      const zone = body.zone === undefined || body.zone === null ? undefined : Number(body.zone)
      return taxiPickupsByHour(requestNow(body), positiveInt(body, 'days'), zone)
    }

    case '/analytics/busiest-pickup-zones': {
      const hasDays = body.days !== undefined && body.days !== null
      const hasHours = body.hours !== undefined && body.hours !== null
      if (hasDays === hasHours) throw new ApiError(422, 'give exactly one of days or hours')
      const hours = hasDays ? positiveInt(body, 'days') * 24 : positiveInt(body, 'hours')
      return busiestPickupZones(requestNow(body), hours)
    }

    case '/analytics/flights-landing-soon':
      return flightsLandingSoon(requestNow(body), positiveInt(body, 'minutes'))

    case '/analytics/flights-landed-by-hour':
      return flightsLandedByHour(requestNow(body), positiveInt(body, 'days'))

    case '/analytics/predicted-demand':
      return predictedDemand(requestNow(body))

    case '/analytics/forecast-quality':
      return forecastQuality(requestNow(body), positiveInt(body, 'days'))

    default:
      throw new ApiError(404, `Mock has no route for ${path}`)
  }
}
