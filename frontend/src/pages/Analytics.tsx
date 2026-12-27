// Analytics (Figma "A · Analytics · Overview / Pickups map / Heat map / Forecast"):
// averages over a chosen period. The four screens share the period selector.
import { useMemo, useState, type ReactNode } from 'react'
import {
  FORECAST_MAX_DAYS,
  useBusiestPickupZones,
  useFlightsLandedByHour,
  useForecastQuality,
  useTaxiPickupsByHour,
} from '../api/hooks'
import type { FlightsHour, HourCount } from '../api/types'
import { BlockChart, HeatGrid, type BlockColumn, type HeatRow } from '../components/charts'
import { PixelButton, Segmented } from '../components/controls'
import { ZoneMap } from '../components/ZoneMap'
import { Caps, Footnote, Legend, Loading, Panel, StatTile } from '../components/ui'
import { JFK_ZONE_ID } from '../config'
import { levelOf } from '../lib/levels'
import { PERIODS, usePeriod } from '../lib/period'
import { HOUR_MS, formatHour, hourStartFromLabel, jfkHour } from '../lib/time'
import styles from './pages.module.css'

const DAY_NAMES = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']
const HOURS = Array.from({ length: 24 }, (_, hour) => hour)
const FOOTNOTE = 'Times are New York local time. "All" = the last 3 years.'

const fmt = (value: number) => Math.round(value).toLocaleString('en-US')
/** Averages: one decimal below 10 ("2.4 flights"), whole numbers above. */
const fmtAvg = (value: number) => (value < 10 ? value.toFixed(1) : fmt(value))
const sum = (values: readonly number[]) => values.reduce((total, value) => total + value, 0)
const hourAxis = (hour: number) => (hour % 6 === 0 ? String(hour).padStart(2, '0') : '')

/** "7 days", "1 year", "3 years". */
function periodText(days: number): string {
  if (days < 365) return `${days} days`
  return days === 365 ? '1 year' : `${Math.round(days / 365)} years`
}

/** Title row with the period selector, shared by the four screens. */
function Header({ title, lead }: { title: string; lead?: ReactNode }) {
  const { period, setPeriod } = usePeriod()
  return (
    <>
      <div className={styles.between}>
        <h1 className={styles.title}>{title}</h1>
        <Segmented label="Period" size="sm" options={PERIODS} value={period} onChange={setPeriod} />
      </div>
      {lead && <p className={styles.lead}>{lead}</p>}
    </>
  )
}

const MIN_GAP_HOURS = 6

/**
 * Leaves out runs of 6+ zero hours. The backend sends 0 for hours it has no
 * records for; JFK is never without flights or pickups that long, so such a
 * run is missing data and would pull the averages down.
 */
function withoutGaps<T>(entries: readonly T[], value: (entry: T) => number): T[] {
  const kept: T[] = []
  let zeros: T[] = []
  for (const entry of entries) {
    if (value(entry) === 0) {
      zeros.push(entry)
      continue
    }
    if (zeros.length < MIN_GAP_HOURS) kept.push(...zeros)
    zeros = []
    kept.push(entry)
  }
  if (zeros.length < MIN_GAP_HOURS) kept.push(...zeros)
  return kept
}

/** Average per New York hour of day (index 0-23); undefined where the data has no such hour. */
function byHourOfDay<T extends { datetime: string }>(entries: readonly T[], value: (entry: T) => number) {
  const sums = new Array<number>(24).fill(0)
  const counts = new Array<number>(24).fill(0)
  for (const entry of entries) {
    const { hour } = jfkHour(hourStartFromLabel(entry.datetime))
    sums[hour] += value(entry)
    counts[hour] += 1
  }
  return HOURS.map((hour) => (counts[hour] ? sums[hour] / counts[hour] : undefined))
}

// ---------- Overview ----------

/** Pearson correlation of two equal-length series; undefined below 24 points or for a flat series. */
function pearson(xs: readonly number[], ys: readonly number[]): number | undefined {
  const n = xs.length
  if (n < 24) return undefined
  const mx = sum(xs) / n
  const my = sum(ys) / n
  let sxy = 0
  let sxx = 0
  let syy = 0
  for (let i = 0; i < n; i++) {
    sxy += (xs[i] - mx) * (ys[i] - my)
    sxx += (xs[i] - mx) ** 2
    syy += (ys[i] - my) ** 2
  }
  return sxx > 0 && syy > 0 ? sxy / Math.sqrt(sxx * syy) : undefined
}

const SHIFTS = [-2, -1, 0, 1, 2, 3, 4] // hours

/**
 * How long after the landings the pickups come, in minutes: the shift at which
 * the hourly flight and pickup series correlate best, refined between whole
 * hours with a parabola through the best shift and its two neighbours.
 */
function pickupDelayMinutes(flights: readonly FlightsHour[], pickups: readonly HourCount[]): number | undefined {
  const pickupsAt = new Map(pickups.map((entry) => [Date.parse(entry.datetime), entry.count]))
  const scores = SHIFTS.map((shift) => {
    const xs: number[] = []
    const ys: number[] = []
    for (const entry of flights) {
      const count = pickupsAt.get(Date.parse(entry.datetime) + shift * HOUR_MS)
      if (count !== undefined) {
        xs.push(entry.flights)
        ys.push(count)
      }
    }
    return pearson(xs, ys)
  })
  if (scores.some((score) => score === undefined)) return undefined
  const r = scores as number[]
  const best = r.indexOf(Math.max(...r))
  let shift = SHIFTS[best]
  if (best > 0 && best < r.length - 1) {
    const curve = r[best - 1] - 2 * r[best] + r[best + 1]
    if (curve < 0) shift += (0.5 * (r[best - 1] - r[best + 1])) / curve
  }
  return Math.round((shift * 60) / 5) * 5
}

function delayText(minutes: number | undefined): string {
  if (minutes === undefined) return 'Not enough data to compare landings and pickups.'
  if (Math.abs(minutes) < 5) return 'Pickups rise and fall in the same hour as the landings.'
  return minutes > 0
    ? `Pickups follow landings by about ${minutes} minutes.`
    : `Pickups come about ${-minutes} minutes before the landings.`
}

/**
 * Totals and the average day for the period: taxi-pickups-by-hour (JFK zone)
 * and flights-landed-by-hour. The forecast error tile (forecast-quality) is
 * hidden when there are no forecasts to compare.
 */
export function AnalyticsOverview() {
  const { days } = usePeriod()
  const pickups = useTaxiPickupsByHour(days, JFK_ZONE_ID)
  const flights = useFlightsLandedByHour(days)
  const quality = useForecastQuality(days)

  const pickupData = useMemo(() => withoutGaps(pickups.data ?? [], (entry) => entry.count), [pickups.data])
  const flightData = useMemo(() => withoutGaps(flights.data ?? [], (entry) => entry.flights), [flights.data])
  const pickupHours = useMemo(() => byHourOfDay(pickupData, (entry) => entry.count), [pickupData])
  const flightHours = useMemo(() => byHourOfDay(flightData, (entry) => entry.flights), [flightData])
  const delay = useMemo(() => pickupDelayMinutes(flightData, pickupData), [flightData, pickupData])
  const missing = [
    { name: 'pickup', hours: (pickups.data?.length ?? 0) - pickupData.length },
    { name: 'flight', hours: (flights.data?.length ?? 0) - flightData.length },
  ].filter((series) => series.hours > 0)

  // Each series is scaled to its own busiest hour: the chart compares timing, not size.
  const pickupMax = Math.max(0, ...pickupHours.map((value) => value ?? 0))
  const flightMax = Math.max(0, ...flightHours.map((value) => value ?? 0))
  const columns: BlockColumn[] = HOURS.map((hour) => {
    const landing = flightHours[hour] ?? 0
    const pickup = pickupHours[hour] ?? 0
    return {
      key: String(hour),
      stacks: [
        {
          value: flightMax ? landing / flightMax : 0,
          color: 'var(--c-empty)',
          title: `${formatHour(hour)} · ${fmtAvg(landing)} flights landing on average`,
        },
        {
          value: pickupMax ? pickup / pickupMax : 0,
          color: 'var(--c-accent)',
          title: `${formatHour(hour)} · ${fmtAvg(pickup)} pickups on average`,
        },
      ],
      label: hourAxis(hour),
    }
  })
  const error = pickups.error ?? flights.error
  const showError = quality.isPending || Boolean(quality.data)

  return (
    <>
      <Header title="Overview" />

      <div className={styles.tiles} style={showError ? undefined : { gridTemplateColumns: 'repeat(2, minmax(0, 1fr))' }}>
        <StatTile
          label="Taxi pickups at JFK"
          value={pickups.isPending ? '…' : pickups.data ? fmt(sum(pickups.data.map((entry) => entry.count))) : '—'}
        />
        <StatTile
          label="Flights landing at JFK"
          value={flights.isPending ? '…' : flights.data ? fmt(sum(flights.data.map((entry) => entry.flights))) : '—'}
        />
        {showError && (
          <StatTile
            label="Forecast error"
            value={quality.data ? `±${fmtAvg(quality.data.mae)}` : '…'}
            sub={`pickups per hour${days > FORECAST_MAX_DAYS ? `, last ${FORECAST_MAX_DAYS} days` : ''}`}
          />
        )}
      </div>

      <Panel gap={18}>
        <div className={styles.stack} style={{ gap: 8 }}>
          <h2 className={styles.panelTitle}>FLIGHTS LANDING AND TAXI PICKUPS PER HOUR</h2>
          <span className={styles.subtitle}>Average day. Compare when the two peak, not how high: a full bar is each one’s own busiest hour.</span>
        </div>
        {error ? (
          <p className={styles.body}>Data could not be loaded: {error.message}</p>
        ) : pickups.isPending || flights.isPending ? (
          <Loading>Counting {periodText(days)} of taxi trips…</Loading>
        ) : (
          <BlockChart
            label="Average flights landing and taxi pickups at JFK per hour of day"
            columns={columns}
            height={200}
            max={1}
            blockHeight={8}
            blockGap={2}
            columnGap={6}
            stackGap={2}
          />
        )}
        <Legend
          items={[
            { label: `Flights landing${flightMax ? ` (full bar = ${fmtAvg(flightMax)})` : ''}`, color: 'var(--c-empty)' },
            { label: `Taxi pickups${pickupMax ? ` (full bar = ${fmtAvg(pickupMax)})` : ''}`, color: 'var(--c-accent)' },
          ]}
        />
      </Panel>

      {!error && (
        <Panel tone="inset" padding="18px 20px" aria-live="polite">
          <span className={styles.boxText}>
            {pickups.isPending || flights.isPending ? 'Comparing landings and pickups…' : delayText(delay)}
            {missing.length > 0 &&
              ` Hours without records are left out: ${missing.map((series) => `${fmt(series.hours)} ${series.name} hours`).join(', ')}.`}
          </span>
        </Panel>
      )}

      <Footnote>{FOOTNOTE} Pickups at the JFK Airport zone; flights from the flight records.</Footnote>
    </>
  )
}

// ---------- Pickups map ----------

/** A zone's share of all pickups, e.g. "12.3%" ("<0.1%" for tiny non-zero shares). */
function shareText(part: number, total: number): string {
  if (!(total > 0)) return '—'
  const percent = (part / total) * 100
  return percent > 0 && percent < 0.1 ? '<0.1%' : `${percent.toFixed(1)}%`
}

/** Pickups per zone over the period (busiest-pickup-zones), on the zone map with a top 10. */
export function AnalyticsPickupsMap() {
  const { days } = usePeriod()
  const zones = useBusiestPickupZones({ days })
  const [selected, setSelected] = useState(JFK_ZONE_ID)

  const values = useMemo(() => new Map((zones.data ?? []).map((z) => [z.location_id, z.pickups])), [zones.data])
  const total = sum([...values.values()])
  const zone = zones.data?.find((z) => z.location_id === selected)
  const empty = zones.data !== undefined && total === 0

  return (
    <>
      <Header title="Pickups by zone" lead="Taxi pickups per zone across the city. Tap a zone." />

      <div className={styles.pair}>
        <Panel padding={14} gap={14} className={styles.mapPanel}>
          <ZoneMap
            label="Taxi pickups per zone in the period"
            values={values}
            selected={selected}
            onSelect={setSelected}
            loading={zones.isPending && `Counting ${periodText(days)} of taxi trips…`}
          />
          <Legend ramp={{ low: 'Few', high: 'Many pickups' }} />
        </Panel>

        <div className={styles.side}>
          <Panel padding={20} gap={10} aria-live="polite">
            {zones.isError ? (
              <span className={styles.boxText}>Pickups could not be loaded: {zones.error.message}</span>
            ) : empty ? (
              <span className={styles.boxText}>No pickups recorded in this period.</span>
            ) : (
              <>
                <span className={styles.subtitle}>{zone?.borough ?? '…'}</span>
                <span className={styles.zoneName}>{zone?.zone ?? 'Loading…'}</span>
                <div className={styles.bigLine} style={{ gap: '0 12px', flexWrap: 'wrap' }}>
                  <span className={styles.numberM}>{zone ? fmt(zone.pickups) : '…'}</span>
                  <span className={styles.boxText}>pickups</span>
                </div>
                {zone && <span className={styles.boxText}>{shareText(zone.pickups, total)} of all pickups</span>}
              </>
            )}
          </Panel>

          <Panel padding={14} gap={10}>
            <Caps>Top 10 zones</Caps>
            {empty && <span className={styles.subtitle}>No data in this period.</span>}
            {(empty ? [] : (zones.data ?? [])).slice(0, 10).map((z, index) => (
              <PixelButton
                key={z.location_id}
                size="sm"
                active={z.location_id === selected}
                aria-pressed={z.location_id === selected}
                className={styles.zoneRow}
                title={`${z.zone}, ${z.borough}`}
                onClick={() => setSelected(z.location_id)}
              >
                <span className={styles.zoneRowName}>
                  {index + 1}. {z.zone}
                </span>
                <span>{fmt(z.pickups)}</span>
              </PixelButton>
            ))}
            {zones.isPending && <span className={styles.subtitle}>Loading…</span>}
          </Panel>
        </div>
      </div>

      <Footnote>{FOOTNOTE} Pickups from the trip records.</Footnote>
    </>
  )
}

// ---------- Heat map (weekly rhythm) ----------

interface Slot {
  key: string
  weekday: number
  hour: number
  average: number
}

/** Average pickups per New York weekday x hour; the hours of each day are added up first (DST). */
function weeklySlots(hours: readonly HourCount[]): Slot[] {
  const perDay = new Map<string, { weekday: number; hour: number; count: number }>()
  for (const entry of hours) {
    const { day, weekday, hour } = jfkHour(hourStartFromLabel(entry.datetime))
    const key = `${day}:${hour}`
    const slot = perDay.get(key) ?? { weekday, hour, count: 0 }
    slot.count += entry.count
    perDay.set(key, slot)
  }
  const totals = new Map<string, { weekday: number; hour: number; sum: number; days: number }>()
  for (const { weekday, hour, count } of perDay.values()) {
    const key = `${weekday}:${hour}`
    const total = totals.get(key) ?? { weekday, hour, sum: 0, days: 0 }
    total.sum += count
    total.days += 1
    totals.set(key, total)
  }
  return [...totals.entries()].map(([key, t]) => ({ key, weekday: t.weekday, hour: t.hour, average: t.sum / t.days }))
}

const slotName = (slot: Slot) => `${DAY_NAMES[slot.weekday]} ${formatHour(slot.hour)}`

/** Average JFK pickups per weekday x hour over the period (taxi-pickups-by-hour, JFK zone). */
export function AnalyticsHeatMap() {
  const { days } = usePeriod()
  const pickups = useTaxiPickupsByHour(days, JFK_ZONE_ID)
  const [selected, setSelected] = useState<string>()

  const slots = useMemo(() => weeklySlots(withoutGaps(pickups.data ?? [], (entry) => entry.count)), [pickups.data])
  const byKey = new Map(slots.map((slot) => [slot.key, slot]))
  const top = slots.reduce<Slot | undefined>((best, slot) => (!best || slot.average > best.average ? slot : best), undefined)
  const max = top?.average ?? 0
  // A period of only zeros has no busiest or quietest hour.
  const busiest = max > 0 ? top : undefined
  const quietest = max > 0 ? slots.reduce((best, slot) => (slot.average < best.average ? slot : best)) : undefined

  const rows: HeatRow[] = DAY_NAMES.map((name, weekday) => ({
    key: name,
    label: name,
    cells: HOURS.map((hour) => {
      const key = `${weekday}:${hour}`
      const slot = byKey.get(key)
      return slot
        ? { key, state: 'value', level: levelOf(slot.average, max), label: `${slotName(slot)} · ${fmtAvg(slot.average)} pickups on average` }
        : { key, state: 'future', label: `${name} ${formatHour(hour)} · no data` }
    }),
  }))
  const current = max > 0 ? (byKey.get(selected ?? '') ?? busiest) : undefined

  return (
    <>
      <Header title="Weekly rhythm" lead="Average JFK pickups by weekday and hour. Tap an hour." />

      <Panel gap={18}>
        {pickups.isError ? (
          <p className={styles.body}>Pickups could not be loaded: {pickups.error.message}</p>
        ) : pickups.isPending ? (
          <Loading>Counting {periodText(days)} of taxi trips…</Loading>
        ) : (
          <HeatGrid
            label="Average taxi pickups at JFK by weekday and hour"
            rows={rows}
            selectedKey={current?.key}
            onSelect={(cell) => setSelected(cell.key)}
          />
        )}
        <Legend ramp={{ low: 'Quiet', high: 'Busy' }} />
      </Panel>

      {!pickups.isError && (
        <div className={styles.notes}>
          <Panel tone="inset" padding="18px 20px" gap={12} aria-live="polite">
            {current ? (
              <>
                <span className={styles.readoutWhen}>{slotName(current).toUpperCase()}</span>
                <span className={styles.boxText}>{fmtAvg(current.average)} pickups on average</span>
              </>
            ) : (
              <span className={styles.boxText}>{pickups.isPending ? 'Loading…' : 'No pickups recorded in this period.'}</span>
            )}
          </Panel>
          <Panel tone="inset" padding="18px 20px" gap={12}>
            <span className={styles.readoutWhen}>BUSIEST HOUR</span>
            <span className={styles.boxText}>{busiest ? `${slotName(busiest)} · ${fmtAvg(busiest.average)}` : '—'}</span>
          </Panel>
          <Panel tone="inset" padding="18px 20px" gap={12}>
            <span className={styles.readoutWhen}>QUIETEST HOUR</span>
            <span className={styles.boxText}>{quietest ? `${slotName(quietest)} · ${fmtAvg(quietest.average)}` : '—'}</span>
          </Panel>
        </div>
      )}

      <Footnote>{FOOTNOTE} Pickups at the JFK Airport zone, from the trip records.</Footnote>
    </>
  )
}

// ---------- Forecast quality ----------

/**
 * Forecast vs actual per hour of day and the model's typical error, from
 * forecast-quality: the model run again for past hours.
 */
export function AnalyticsForecast() {
  const { days } = usePeriod()
  const quality = useForecastQuality(days)
  const data = quality.data

  const actual = useMemo(() => byHourOfDay(data?.hours ?? [], (entry) => entry.actual), [data])
  const forecast = useMemo(() => byHourOfDay(data?.hours ?? [], (entry) => entry.forecast), [data])
  const missing = quality.isPending ? '…' : '—'

  const columns: BlockColumn[] = HOURS.map((hour) => {
    const value = actual[hour] ?? 0
    const predicted = forecast[hour]
    return {
      key: String(hour),
      stacks: [
        {
          value,
          color: 'var(--c-empty)',
          title: `${formatHour(hour)} · ${fmtAvg(value)} pickups on average${predicted !== undefined ? `, forecast ${fmtAvg(predicted)}` : ''}`,
          marker: predicted !== undefined ? { value: predicted, color: 'var(--c-accent)' } : undefined,
        },
      ],
      label: hourAxis(hour),
    }
  })

  return (
    <>
      <Header
        title="Forecast quality"
        lead={days > FORECAST_MAX_DAYS && `Forecasts are compared for the last ${FORECAST_MAX_DAYS} days at most.`}
      />

      <div className={styles.tiles} style={{ gridTemplateColumns: 'repeat(2, minmax(0, 1fr))' }}>
        <StatTile
          label="Typical error"
          value={data ? `±${fmtAvg(data.mae)}` : missing}
          sub={data && 'pickups per hour'}
        />
        <StatTile label="Model" value={<span className={styles.tileText}>{data?.model ?? missing}</span>} />
      </div>

      <Panel gap={18}>
        <div className={styles.stack} style={{ gap: 8 }}>
          <h2 className={styles.panelTitle}>FORECAST (1 H AHEAD) VS ACTUAL PICKUPS, PER HOUR</h2>
          <span className={styles.subtitle}>Average day for the period, JFK taxi rank.</span>
        </div>
        {data ? (
          <BlockChart
            label="Average forecast and actual taxi pickups at JFK per hour of day"
            columns={columns}
            height={200}
            blockHeight={8}
            blockGap={2}
            columnGap={6}
          />
        ) : quality.isPending ? (
          <Loading>Comparing {periodText(Math.min(days, FORECAST_MAX_DAYS))} of forecasts with the real pickups…</Loading>
        ) : (
          <p className={styles.body}>
            {quality.isError
              ? `Forecasts could not be loaded: ${quality.error.message}`
              : 'No taxi records in this period, so there is nothing to compare.'}
          </p>
        )}
        <Legend
          items={[
            { label: 'Actual', color: 'var(--c-empty)' },
            { label: 'Forecast', kind: 'outline' },
          ]}
        />
      </Panel>

      <Footnote>{FOOTNOTE} Typical error = mean absolute error per hour over the period.</Footnote>
    </>
  )
}
