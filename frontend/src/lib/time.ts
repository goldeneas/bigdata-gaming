// Time helpers. Everything the backend returns is UTC.
import { JFK_TIME_ZONE } from '../config'

export const MINUTE_MS = 60_000
export const HOUR_MS = 60 * MINUTE_MS
export const DAY_MS = 24 * HOUR_MS

/** Start of the UTC hour that contains `time`. */
export function floorHour(time: Date | number): Date {
  const ms = typeof time === 'number' ? time : time.getTime()
  return new Date(Math.floor(ms / HOUR_MS) * HOUR_MS)
}

/**
 * Hourly entries are labeled with the END of their hour ("2026-12-14T11:59Z"
 * covers 11:00-11:59 UTC). Returns the start of that hour.
 */
export function hourStartFromLabel(label: string): Date {
  return floorHour(Date.parse(label))
}

/** The backend's label for the hour starting at `hourStart`. */
export function hourLabel(hourStart: Date): string {
  const end = new Date(hourStart.getTime() + 59 * MINUTE_MS)
  return end.toISOString().slice(0, 16) + 'Z'
}

/** ISO 8601 without milliseconds, e.g. "2023-01-05T10:30:00Z". */
export function toIsoSeconds(time: Date): string {
  return time.toISOString().replace(/\.\d{3}Z$/, 'Z')
}

/** Parses a user-entered or stored time; undefined when it isn't a valid date. */
export function parseTime(value: string | null | undefined): Date | undefined {
  if (!value) return undefined
  const ms = Date.parse(value)
  return Number.isNaN(ms) ? undefined : new Date(ms)
}

const jfkFormat = new Intl.DateTimeFormat('en-US', {
  timeZone: JFK_TIME_ZONE,
  weekday: 'short',
  day: 'numeric',
  month: 'short',
  year: 'numeric',
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
})

/** "Thu, Jan 5, 2023, 13:20" in JFK local time. */
export function formatJfkTime(time: Date): string {
  return jfkFormat.format(time)
}

/** A moment as JFK local calendar values. `day` counts days since 1970-01-01 (local). */
export interface JfkHour {
  day: number
  /** Monday = 0 … Sunday = 6 */
  weekday: number
  hour: number
}

const jfkParts = new Intl.DateTimeFormat('en-US', {
  timeZone: JFK_TIME_ZONE,
  year: 'numeric',
  month: 'numeric',
  day: 'numeric',
  hour: 'numeric',
  hourCycle: 'h23',
})

/** Converts a moment to JFK local day/weekday/hour (DST-aware via Intl). */
export function jfkHour(time: Date): JfkHour {
  const parts: Record<string, number> = {}
  for (const part of jfkParts.formatToParts(time)) parts[part.type] = Number(part.value)
  const day = Date.UTC(parts.year, parts.month - 1, parts.day) / DAY_MS
  return { day, weekday: (new Date(day * DAY_MS).getUTCDay() + 6) % 7, hour: parts.hour }
}

// JfkHour.day is already a local calendar day encoded as UTC midnight, so it is
// formatted in UTC (formatting it in New York would shift it to the day before).
const dayFormat = new Intl.DateTimeFormat('en-US', {
  timeZone: 'UTC',
  weekday: 'short',
  month: 'short',
  day: 'numeric',
})

/** "Tue, Jan 3" for a JfkHour.day. */
export function formatJfkDay(day: number): string {
  return dayFormat.format(new Date(day * DAY_MS))
}

/** "17:00" */
export const formatHour = (hour: number) => `${String(hour % 24).padStart(2, '0')}:00`

const clockFormat = new Intl.DateTimeFormat('en-US', {
  timeZone: JFK_TIME_ZONE,
  hour: '2-digit',
  minute: '2-digit',
  hourCycle: 'h23',
})

/** "17:42" in JFK local time. */
export const formatJfkClock = (time: Date | number) => clockFormat.format(time)
