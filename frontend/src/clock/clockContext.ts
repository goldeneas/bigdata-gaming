// The time the dashboard asks the backend about.
//
// The streaming job replays past data (e.g. 2023), but the backend defaults to
// the real current time. So the dashboard can run on a *simulated* time that
// is sent as `now` with every analytics request.
import { createContext, useContext } from 'react'
import { parseTime, toIsoSeconds } from '../lib/time'

export type ClockSetting =
  | { mode: 'real' }
  /** `at`: ISO time the dashboard pretends it is. */
  | { mode: 'simulated'; at: string }

export interface Clock {
  setting: ClockSetting
  setSetting: (setting: ClockSetting) => void
  /** Value for the requests' `now` field; undefined = backend's real time. */
  nowParam: string | undefined
  /** The time to show and compute with in the UI. */
  now: Date
}

export const STORAGE_KEY = 'jfk.clock'

export const ClockContext = createContext<Clock | null>(null)

/** The current clock; every API hook reads `nowParam` from here. */
export function useClock(): Clock {
  const clock = useContext(ClockContext)
  if (!clock) throw new Error('useClock must be used inside <ClockProvider>')
  return clock
}

/** Normalizes a setting: an invalid simulated time falls back to real time. */
export function normalize(setting: ClockSetting): ClockSetting {
  if (setting.mode === 'simulated') {
    const at = parseTime(setting.at)
    return at ? { mode: 'simulated', at: toIsoSeconds(at) } : { mode: 'real' }
  }
  return setting
}

function fromStorage(): ClockSetting | undefined {
  try {
    const stored = localStorage.getItem(STORAGE_KEY)
    if (!stored) return undefined
    const parsed = JSON.parse(stored) as ClockSetting
    return parsed?.mode === 'real' || parsed?.mode === 'simulated' ? parsed : undefined
  } catch {
    return undefined
  }
}

/** ?now=2023-01-05T10:30Z  >  saved setting  >  VITE_SIM_NOW  >  real time. */
export function initialSetting(): ClockSetting {
  const fromUrl = new URLSearchParams(window.location.search).get('now')
  if (fromUrl) return normalize({ mode: 'simulated', at: fromUrl })

  const stored = fromStorage()
  if (stored) return normalize(stored)

  const fromEnv = import.meta.env.VITE_SIM_NOW as string | undefined
  if (fromEnv) return normalize({ mode: 'simulated', at: fromEnv })

  return { mode: 'real' }
}
