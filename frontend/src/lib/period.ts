// The analytics period (7 days / 30 days / 1 year / All). One value for all
// four analytics screens, saved in localStorage like the theme.
import { useSyncExternalStore } from 'react'

export type Period = '7d' | '30d' | '1y' | 'all'

export const PERIODS: readonly { value: Period; label: string; days: number }[] = [
  { value: '7d', label: '7 days', days: 7 },
  { value: '30d', label: '30 days', days: 30 },
  { value: '1y', label: '1 year', days: 365 },
  // "All" = the last 3 years: the backend needs a window, and the trip records start in 2023.
  { value: 'all', label: 'All', days: 3 * 365 },
]

const STORAGE_KEY = 'jfk.period'
const listeners = new Set<() => void>()

function readStored(): Period {
  try {
    const stored = localStorage.getItem(STORAGE_KEY)
    return PERIODS.find((period) => period.value === stored)?.value ?? '7d'
  } catch {
    return '7d'
  }
}

let current: Period = readStored()

function setPeriod(period: Period): void {
  current = period
  try {
    localStorage.setItem(STORAGE_KEY, period)
  } catch {
    // Private mode etc.: the period still applies for this visit.
  }
  listeners.forEach((listener) => listener())
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener)
  return () => listeners.delete(listener)
}

/** The selected period, its length in days, and a setter. */
export function usePeriod(): { period: Period; days: number; setPeriod: (period: Period) => void } {
  const period = useSyncExternalStore(subscribe, () => current)
  const days = PERIODS.find((option) => option.value === period)?.days ?? 7
  return { period, days, setPeriod }
}
