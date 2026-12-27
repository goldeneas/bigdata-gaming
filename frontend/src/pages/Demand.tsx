// Taxi mode · Demand (Figma "A · Driver · Demand"): the JFK forecast for the
// current hour, the last completed hour, and pickups per hour week by week.
import { useMemo, useState } from 'react'
import {
  useFlightsLandingSoon,
  useForecastQuality,
  usePredictedDemand,
  useTaxiPickupsByHour,
} from '../api/hooks'
import type { HourCount } from '../api/types'
import { useClock } from '../clock/clockContext'
import { HeatGrid, type HeatCell, type HeatRow } from '../components/charts'
import { PixelButton } from '../components/controls'
import { Footnote, Legend, Loading, Panel, Tag } from '../components/ui'
import { JFK_ZONE_ID } from '../config'
import { LEVEL_NAMES, levelOf } from '../lib/levels'
import { HOUR_MS, floorHour, formatHour, formatJfkDay, hourStartFromLabel, jfkHour } from '../lib/time'
import styles from './pages.module.css'

const WEEKS = 5 // this week + 4 full past weeks
const HISTORY_DAYS = WEEKS * 7
const DAY_NAMES = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']

const cellKey = (day: number, hour: number) => `${day}:${hour}`
const fmt = (value: number) => Math.round(value).toLocaleString('en-US')

/**
 * Pickups per JFK local (day, hour). DST fall-back hours are added together.
 * The backend sends 0 for hours it has no records for, so the hours before the
 * first pickup are left out: they are missing data, not quiet hours.
 */
function byLocalHour(hours: readonly HourCount[]): Map<string, number> {
  const counts = new Map<string, number>()
  const firstWithData = hours.findIndex((entry) => entry.count > 0)
  if (firstWithData === -1) return counts
  for (const entry of hours.slice(firstWithData)) {
    const { day, hour } = jfkHour(hourStartFromLabel(entry.datetime))
    const key = cellKey(day, hour)
    counts.set(key, (counts.get(key) ?? 0) + entry.count)
  }
  return counts
}

interface Readout {
  when: string
  text: string
}

interface Grid {
  weeks: HeatRow[][] // [0] = this week
  readouts: Map<string, Readout>
  forecastKey: string
  lastKey: string
}

/**
 * Builds the week grids. `target` is the hour in progress: the model forecasts
 * it, the hours before it are completed (counted), the hours after are "not yet".
 */
function buildGrid(counts: Map<string, number>, target: Date, forecast: number | undefined, max: number): Grid {
  const now = jfkHour(target)
  const nowIndex = now.day * 24 + now.hour
  const thisMonday = now.day - now.weekday
  const last = jfkHour(new Date(target.getTime() - HOUR_MS))
  const readouts = new Map<string, Readout>()

  const weeks = Array.from({ length: WEEKS }, (_, week) =>
    DAY_NAMES.map((name, weekday): HeatRow => {
      const day = thisMonday - week * 7 + weekday
      const cells = Array.from({ length: 24 }, (_, hour): HeatCell => {
        const key = cellKey(day, hour)
        const when = `${formatJfkDay(day)} · ${formatHour(hour)}`
        const index = day * 24 + hour
        const value = counts.get(key)
        let cell: HeatCell
        let text: string
        if (index === nowIndex && forecast !== undefined) {
          text = `${fmt(forecast)} pickups expected (forecast)`
          cell = { key, state: 'forecast', level: levelOf(forecast, max), label: `${when} · ${text}` }
        } else if (index >= nowIndex) {
          text = 'not yet'
          cell = { key, state: 'future', label: `${when} · ${text}` }
        } else if (value === undefined) {
          text = 'no data'
          cell = { key, state: 'future', label: `${when} · ${text}` }
        } else {
          text = `${fmt(value)} pickups`
          cell = { key, state: 'value', level: levelOf(value, max), label: `${when} · ${text}` }
        }
        readouts.set(key, { when, text })
        return cell
      })
      return { key: `${day}`, label: name, cells }
    }),
  )
  return { weeks, readouts, forecastKey: cellKey(now.day, now.hour), lastKey: cellKey(last.day, last.hour) }
}

/** Average of the same weekday and hour over the 4 weeks before `day`/`hour` (only weeks with data). */
function normalHour(counts: Map<string, number>, day: number, hour: number): number | undefined {
  const values = [1, 2, 3, 4]
    .map((weeksBack) => counts.get(cellKey(day - weeksBack * 7, hour)))
    .filter((value): value is number => value !== undefined)
  return values.length ? values.reduce((sum, value) => sum + value, 0) / values.length : undefined
}

/** Stepper label for a week offset (0 = this week). */
function weekLabel(week: number): string {
  if (week === 0) return 'This week'
  if (week === 1) return 'Last week'
  return `${week} weeks ago`
}

/**
 * Endpoints: taxi-pickups-by-hour (JFK zone) for the grid and the last-hour
 * box, first 7 days so this week shows quickly, then all 35; predicted-demand for the forecast (null = no model on this
 * backend), flights-landing-soon (60 min) for the flight count, and
 * forecast-quality (7 days) for the "usually right within" line.
 */
export default function Demand() {
  const { now } = useClock()
  const thisWeek = useTaxiPickupsByHour(7, JFK_ZONE_ID)
  const history = useTaxiPickupsByHour(HISTORY_DAYS, JFK_ZONE_ID, !thisWeek.isPending)
  const pickups = history.data ? history : thisWeek
  const predicted = usePredictedDemand()
  const quality = useForecastQuality(7)
  const flights = useFlightsLandingSoon(60)
  const [week, setWeek] = useState(0)
  const [selected, setSelected] = useState<string>()

  // The hour in progress; as a number so it only changes once an hour.
  const targetMs = floorHour(now).getTime()
  const forecast = predicted.data?.find((zone) => zone.zone_id === JFK_ZONE_ID)?.predicted
  const counts = useMemo(() => byLocalHour(pickups.data ?? []), [pickups.data])
  // Colour scale: the busiest hour of the period (or the forecast, if higher).
  const max = Math.max(1, forecast ?? 0, ...counts.values())
  const grid = useMemo(() => buildGrid(counts, new Date(targetMs), forecast, max), [counts, targetMs, forecast, max])

  const lastHour = pickups.data?.at(-1)
  const last = lastHour ? jfkHour(hourStartFromLabel(lastHour.datetime)) : undefined
  const normal = last && normalHour(counts, last.day, last.hour)
  const selectedKey = selected ?? (forecast !== undefined ? grid.forecastKey : grid.lastKey)
  const readout = grid.readouts.get(selectedKey)
  const targetHour = jfkHour(new Date(targetMs)).hour
  const hourRange = `${formatHour(targetHour)}–${formatHour(targetHour + 1)}`

  return (
    <>
      <div className={styles.pair}>
        <Panel tone="accent" padding="22px 24px" className={styles.forecastBox}>
          <span className={styles.boxLabel}>FORECAST · {hourRange}</span>
          <div className={styles.bigLine}>
            <span className={styles.big}>{predicted.isPending ? '…' : forecast !== undefined ? fmt(forecast) : '—'}</span>
            <span className={styles.bigText}>
              {forecast !== undefined || predicted.isPending
                ? 'pickups expected at the JFK taxi rank'
                : predicted.isError
                  ? 'forecast could not be loaded'
                  : 'no forecast model available yet'}
            </span>
          </div>
          {forecast !== undefined && <Tag>{LEVEL_NAMES[levelOf(forecast, max)]}</Tag>}
          <span className={styles.boxText}>
            {[
              quality.data && `Usually right within ±${fmt(quality.data.mae)}`,
              flights.data && `${flights.data.length} ${flights.data.length === 1 ? 'flight lands' : 'flights land'} in the next hour`,
            ]
              .filter(Boolean)
              .join(' · ')}
          </span>
        </Panel>

        <Panel padding="22px 24px" gap={12} className={styles.lastBox}>
          <span className={`${styles.boxLabel} ${styles.muted}`}>LAST HOUR · ACTUAL</span>
          <span className={styles.number}>{pickups.isPending ? '…' : lastHour ? fmt(lastHour.count) : '—'}</span>
          <span className={styles.boxText}>
            {lastHour && last && normal
              ? `pickups · ${percentVs(lastHour.count, normal)} vs the average ${DAY_NAMES[last.weekday]} ${formatHour(last.hour)} (${fmt(normal)})`
              : `pickups${pickups.data && history.isPending ? ' · comparing with earlier weeks…' : ''}`}
          </span>
        </Panel>
      </div>

      <Panel gap={18}>
        <div className={styles.between}>
          <div className={styles.stack} style={{ gap: 8 }}>
            <h2 className={styles.panelTitle}>PICKUPS PER HOUR</h2>
            <span className={styles.subtitle}>Past weeks from trip records. Tap an hour.</span>
          </div>
          <div className={styles.stepper}>
            <PixelButton aria-label="Earlier week" disabled={week === WEEKS - 1} onClick={() => setWeek(week + 1)}>
              {'<'}
            </PixelButton>
            <span className={styles.stepperLabel}>{weekLabel(week).toUpperCase()}</span>
            <PixelButton aria-label="Later week" disabled={week === 0} onClick={() => setWeek(week - 1)}>
              {'>'}
            </PixelButton>
          </div>
        </div>

        {pickups.isError ? (
          <p className={styles.body}>Pickups could not be loaded: {pickups.error.message}</p>
        ) : pickups.isPending ? (
          <Loading>Counting the taxi trips of this week…</Loading>
        ) : week > 0 && history.isPending ? (
          <Loading>Counting the taxi trips of earlier weeks…</Loading>
        ) : week > 0 && history.isError ? (
          <p className={styles.body}>Earlier weeks could not be loaded: {history.error.message}</p>
        ) : (
          <HeatGrid
            label={`Pickups per hour at JFK, ${weekLabel(week).toLowerCase()}`}
            rows={grid.weeks[week]}
            selectedKey={selectedKey}
            onSelect={(cell) => setSelected(cell.key)}
          />
        )}

        <Legend
          ramp={{ low: 'Quiet', high: 'Busy' }}
          items={[
            { label: 'Forecast', color: 'var(--c-accent)', kind: 'forecast' },
            { label: 'Not yet', kind: 'future' },
          ]}
        />
      </Panel>

      {!pickups.isError && (
        <Panel tone="inset" padding="18px 20px" gap={10} className={styles.readout} aria-live="polite">
          {pickups.isPending ? (
            <span className={styles.readoutText}>Loading pickups…</span>
          ) : (
            readout && (
              <>
                <span className={styles.readoutWhen}>{readout.when.toUpperCase()}</span>
                <span className={styles.readoutText}>· {readout.text}</span>
              </>
            )
          )}
        </Panel>
      )}

      <Footnote>Times are New York local time. Pickups from the trip records; forecast from the demand model.</Footnote>
    </>
  )
}

/** "+12%" / "-5%": the last hour against the 4-week average of that hour. */
function percentVs(actual: number, normal: number): string {
  const percent = Math.round(((actual - normal) / normal) * 100)
  return `${percent >= 0 ? '+' : ''}${percent}%`
}
