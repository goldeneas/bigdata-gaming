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
