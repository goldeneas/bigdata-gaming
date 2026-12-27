// Provides the dashboard clock (see clockContext.ts) to the whole app.
import { useEffect, useMemo, useState, type ReactNode } from 'react'
import { MINUTE_MS } from '../lib/time'
import {
  ClockContext,
  STORAGE_KEY,
  initialSetting,
  normalize,
  type Clock,
  type ClockSetting,
} from './clockContext'

/**
 * Holds the clock setting (saved in localStorage) and exposes `now` and
 * `nowParam`. A simulated time stays fixed until the user changes it; real
 * time is refreshed every minute.
 */
export function ClockProvider({ children }: { children: ReactNode }) {
  const [setting, setRawSetting] = useState<ClockSetting>(initialSetting)
  // Real time ticks once a minute so "now" in the UI doesn't go stale.
  const [realNow, setRealNow] = useState(() => new Date())

  useEffect(() => {
    if (setting.mode !== 'real') return
    const timer = window.setInterval(() => setRealNow(new Date()), MINUTE_MS)
    return () => window.clearInterval(timer)
  }, [setting.mode])

  const clock = useMemo<Clock>(() => {
    const setSetting = (next: ClockSetting) => {
      const normalized = normalize(next)
      localStorage.setItem(STORAGE_KEY, JSON.stringify(normalized))
      // A ?now= link only sets the starting value; drop it so a reload keeps this choice.
      const url = new URL(window.location.href)
      if (url.searchParams.has('now')) {
        url.searchParams.delete('now')
        window.history.replaceState(window.history.state, '', url)
      }
      setRawSetting(normalized)
    }
    if (setting.mode === 'simulated') {
      return { setting, setSetting, nowParam: setting.at, now: new Date(setting.at) }
    }
    return { setting, setSetting, nowParam: undefined, now: realNow }
  }, [setting, realNow])

  return <ClockContext.Provider value={clock}>{children}</ClockContext.Provider>
}
