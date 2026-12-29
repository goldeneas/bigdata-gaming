// Page frame of every dashboard screen: menu (navigation, display theme,
// clock), header with the dashboard tabs, and the skyline footer.
import { useState, type FormEvent, type ReactNode } from 'react'
import { Outlet, useLocation, useNavigate } from 'react-router-dom'
import { PixelButton, PixelLink, Segmented, SegmentedLinks } from '../components/controls'
import type { PixelIconName } from '../components/pixelIcons'
import { Caps, Panel, PixelIcon } from '../components/ui'
import { useClock } from '../clock/clockContext'
import { useTheme } from '../lib/theme'
import { HOUR_MS, formatHour, formatJfkTime, toIsoSeconds } from '../lib/time'
import styles from './AppShell.module.css'

export type ShellMode = 'live' | 'analytics'

interface NavItem {
  to: string
  label: string
  icon: PixelIconName
}

/** Menu entries per dashboard (Figma: Taxi mode menu, Analytics menu). */
const NAV: Record<ShellMode, readonly NavItem[]> = {
  live: [
    { to: '/taxi/demand', label: 'Demand', icon: 'demand' },
    { to: '/taxi/map', label: 'Map', icon: 'pin' },
  ],
  analytics: [
    { to: '/analytics/overview', label: 'Overview', icon: 'list' },
    { to: '/analytics/pickups-map', label: 'Pickups map', icon: 'pin' },
    { to: '/analytics/heat-map', label: 'Heat map', icon: 'heat' },
    { to: '/analytics/forecast', label: 'Forecast', icon: 'forecast' },
  ],
}

const BRAND: Record<ShellMode, string> = {
  live: 'JFK · LIVE',
  analytics: 'JFK · ANALYTICS',
}

const DASHBOARD_TABS = [
  { to: '/taxi', label: 'Taxi mode' },
  { to: '/analytics', label: 'Analytics' },
] as const

// ---------- shared with the Home screen ----------

/** "JFK · LIVE" with the live icon. */
export function Brand({ children }: { children: ReactNode }) {
  return (
    <p className={styles.brand}>
      <PixelIcon name="live" />
      {children}
    </p>
  )
}

/** Night/Day switch (saved in localStorage). */
export function ThemeToggle({ fill = false }: { fill?: boolean }) {
  const [theme, setTheme] = useTheme()
  return (
    <Segmented
      label="Display"
      fill={fill}
      options={[
        { value: 'night', label: 'Night' },
        { value: 'day', label: 'Day' },
      ]}
      value={theme}
      onChange={setTheme}
    />
  )
}

// ---------- menu ----------

/** Left menu: Back/Home, the dashboard's pages, theme and clock. */
function Menu({ mode }: { mode: ShellMode }) {
  const navigate = useNavigate()
  const location = useLocation()

  // "default" = the first page of this visit: Back would leave the app, so go Home.
  const back = () => (location.key === 'default' ? navigate('/') : navigate(-1))

  return (
    <Panel as="aside" className={styles.menu} padding="18px" gap={18} aria-label="Menu">
      <div className={styles.menuTop}>
        <PixelButton size="icon" icon="back" aria-label="Back" title="Back" onClick={back} />
        <PixelLink size="icon" icon="home" to="/" end aria-label="Home" title="Home" />
      </div>

      <Caps>Menu</Caps>
      <nav className={styles.nav} aria-label={mode === 'live' ? 'Taxi mode' : 'Analytics'}>
        {NAV[mode].map((item) => (
          <PixelLink key={item.to} to={item.to} size="nav" icon={item.icon}>
            {item.label}
          </PixelLink>
        ))}
      </nav>

      <div className={styles.spacer} />

      <Caps>Display</Caps>
      <ThemeToggle fill />

      <Caps>Clock</Caps>
      <ClockSetting />
    </Panel>
  )
}

// Starting value for Replay: a moment inside the 2023 datasets.
const DEFAULT_SIM = '2023-01-05T18:00:00Z'

const EARLIEST_DAY = '2011-01-01' // first year of the taxi data
const HOURS = Array.from({ length: 24 }, (_, hour) => hour)

/**
 * Real time, or a simulated "now" sent to the backend with every request
 * (the stream replays past data, so live windows need a past time). Picked in
 * UTC like the times in the stream's log, and shown in New York time too.
 */
function ClockSetting() {
  const { setting, setSetting, now } = useClock()
  const applied = setting.mode === 'simulated' ? setting.at : undefined
  const [draft, setDraft] = useState(applied ?? DEFAULT_SIM)
  const time = new Date(draft)
  const day = draft.slice(0, 10)
  const changed = draft !== applied

  const pick = (newDay: string, hour: number) => setDraft(`${newDay}T${String(hour).padStart(2, '0')}:00:00Z`)
  const step = (hours: number) => setDraft(toIsoSeconds(new Date(time.getTime() + hours * HOUR_MS)))

  function apply(event: FormEvent) {
    event.preventDefault()
    setSetting({ mode: 'simulated', at: draft })
  }

  return (
    <div className={styles.clock}>
      <Segmented
        label="Clock"
        fill
        options={[
          { value: 'real', label: 'Real' },
          { value: 'simulated', label: 'Replay' },
        ]}
        value={setting.mode}
        onChange={(mode) => setSetting(mode === 'real' ? { mode } : { mode, at: draft })}
      />
      <span className={styles.clockNow}>{formatJfkTime(now)} NY</span>
      {setting.mode === 'simulated' && (
        <form className={styles.clockForm} onSubmit={apply}>
          <span className={styles.clockNote}>Go to (UTC, as in the stream log):</span>
          <input
            type="date"
            className={styles.clockInput}
            value={day}
            min={EARLIEST_DAY}
            required
            // Empty while a date is being typed: keep the last complete one.
            onChange={(event) => event.target.value && pick(event.target.value, time.getUTCHours())}
            aria-label="Replay date (UTC)"
          />
          <div className={styles.clockHour}>
            <PixelButton size="sm" aria-label="One hour earlier" title="One hour earlier" onClick={() => step(-1)}>
              {'<'}
            </PixelButton>
            <select
              className={styles.clockInput}
              value={time.getUTCHours()}
              onChange={(event) => pick(day, Number(event.target.value))}
              aria-label="Replay hour (UTC)"
            >
              {HOURS.map((hour) => (
                <option key={hour} value={hour}>
                  {formatHour(hour)}
                </option>
              ))}
            </select>
            <PixelButton size="sm" aria-label="One hour later" title="One hour later" onClick={() => step(1)}>
              {'>'}
            </PixelButton>
          </div>
          {changed && <span className={styles.clockNote}>= {formatJfkTime(time)} NY</span>}
          <PixelButton type="submit" size="sm" active={changed} disabled={!changed}>
            {changed ? 'Go' : 'Showing this time'}
          </PixelButton>
          <span className={styles.clockNote}>Pick a time the stream has already passed; later hours are still empty.</span>
        </form>
      )}
    </div>
  )
}

// ---------- shell ----------

/** Menu + header + skyline around the current dashboard screen (<Outlet />). */
export function AppShell({ mode }: { mode: ShellMode }) {
  return (
    <div className={styles.page}>
      <div className={styles.skyline} aria-hidden />
      <div className={styles.layout}>
        <Menu mode={mode} />
        <main className={styles.main}>
          <header className={styles.header}>
            <Brand>{BRAND[mode]}</Brand>
            <SegmentedLinks label="Dashboards" links={DASHBOARD_TABS} />
          </header>
          <Outlet />
        </main>
      </div>
    </div>
  )
}
