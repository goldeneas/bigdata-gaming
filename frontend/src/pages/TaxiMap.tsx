// Taxi mode · Map (Figma "A · Driver · Map · Pickups / Flights"): pickups per
// zone on the pixel map, and the flights landing at JFK in the next hour.
import { useMemo, useState } from 'react'
import { useNavigate, useSearchParams } from 'react-router-dom'
import { useBusiestPickupZones, useFlightsLandingSoon, usePredictedDemand } from '../api/hooks'
import type { Flight } from '../api/types'
import { useClock } from '../clock/clockContext'
import { BlockChart, type BlockColumn } from '../components/charts'
import { PixelButton, PixelLink, Segmented, SegmentedLinks } from '../components/controls'
import { ZoneMap } from '../components/ZoneMap'
import { Caps, Footnote, Legend, Panel, PixelIcon, Swatch } from '../components/ui'
import { JFK_ZONE_ID } from '../config'
import { LEVEL_NAMES, levelColor, zoneLevel } from '../lib/levels'
import { MINUTE_MS, formatJfkClock } from '../lib/time'
import styles from './pages.module.css'

const MAP_TABS = [
  { to: '/taxi/map/pickups', label: 'Pickups', icon: 'pin' },
  { to: '/taxi/map/flights', label: 'Flights', icon: 'plane' },
] as const

const fmt = (value: number) => value.toLocaleString('en-US')
const flightsText = (count: number) => `${fmt(count)} ${count === 1 ? 'flight' : 'flights'}`

/** Whole minutes from now until the flight lands (at least 0), matching the clock time shown. */
const minutesUntil = (flight: Flight, now: Date) =>
  Math.max(0, Math.floor((flight.last_seen_ts - now.getTime()) / MINUTE_MS))

// ---------- Pickups ----------

type TimeWindow = 'live' | 'past' | 'next'

/** One zone on the map, from busiest-pickup-zones or predicted-demand. */
interface ZoneCount {
  location_id: number
  borough: string
  zone: string
  pickups: number
}

const parseTime = (value: string | null): TimeWindow => (value === 'past' || value === 'next' ? value : 'live')

/**
 * Pickups per zone: "Live" = the last completed hour and "Past" = the last
 * 7 days (busiest-pickup-zones), "Next hour" = the model's prediction for the
 * current hour (predicted-demand). Kept in the URL as ?time=past / ?time=next.
 */
export function MapPickups() {
  const [params, setParams] = useSearchParams()
  const time = parseTime(params.get('time'))
  const forecast = time === 'next'
  const actual = useBusiestPickupZones(time === 'live' ? { hours: 1 } : { days: 7 }, !forecast)
  const predicted = usePredictedDemand(forecast)
  const zones = forecast ? predicted : actual
  const [selected, setSelected] = useState(JFK_ZONE_ID)

  // Predictions come as decimals, rounded here like the counts. null = backend has no model endpoint.
  const unavailable = forecast && predicted.data === null
  const rows = useMemo<ZoneCount[] | undefined>(() => {
    if (!forecast) return actual.data
    return predicted.data?.map((z) => ({
      location_id: z.zone_id,
      borough: z.borough,
      zone: z.zone,
      pickups: Math.round(z.predicted),
    }))
  }, [forecast, actual.data, predicted.data])

  const values = useMemo(() => new Map((rows ?? []).map((z) => [z.location_id, z.pickups])), [rows])
  const max = Math.max(1, ...values.values())
  const zone = rows?.find((z) => z.location_id === selected)
  const period = time === 'live' ? 'last hour' : time === 'past' ? 'last 7 days' : 'next hour'
  const unit = forecast ? 'expected pickups' : 'pickups'
  // The backend lists every zone, with 0 where nothing happened: all zeros = no data in the window yet.
  const empty = unavailable || (rows !== undefined && rows.every((z) => z.pickups === 0))

  return (
    <>
      <div className={styles.between}>
        <SegmentedLinks label="Map view" size="lg" links={MAP_TABS} />
        <Segmented
          label="Time"
          options={[
            { value: 'live', label: 'Live' },
            { value: 'past', label: 'Past' },
            { value: 'next', label: 'Next hour' },
          ]}
          value={time}
          onChange={(value) => setParams(value === 'live' ? {} : { time: value }, { replace: true })}
        />
      </div>
      <p className={styles.lead}>
        {forecast ? 'Predicted taxi pickups per zone in the next hour.' : `Taxi pickups per zone in the ${period}.`} Tap
        a zone.
      </p>

      <div className={styles.pair}>
        <Panel padding={14} gap={14} className={styles.mapPanel}>
          <ZoneMap
            label={forecast ? 'Predicted taxi pickups per zone in the next hour' : `Taxi pickups per zone in the ${period}`}
            values={values}
            selected={selected}
            onSelect={setSelected}
            loading={zones.isPending && (forecast ? 'Predicting the next hour…' : `Counting the pickups of the ${period}…`)}
          />
          <Legend ramp={{ low: 'Few', high: forecast ? 'Many expected' : 'Many pickups' }} />
        </Panel>

        <div className={styles.side}>
          <Panel padding={20} gap={10} aria-live="polite">
            {zones.isError ? (
              <span className={styles.boxText}>
                {forecast ? 'Prediction' : 'Pickups'} could not be loaded: {zones.error.message}
              </span>
            ) : unavailable ? (
              <span className={styles.boxText}>No prediction available: the backend has no demand model.</span>
            ) : empty ? (
              <span className={styles.boxText}>No pickups recorded in the {period}. In Replay, the stream may not have reached this time yet.</span>
            ) : (
              <>
                <span className={`${styles.subtitle}`}>{zone?.borough ?? '…'}</span>
                <span className={styles.zoneName}>{zone?.zone ?? 'Loading…'}</span>
                <div className={styles.bigLine} style={{ gap: 12 }}>
                  <span className={styles.numberM}>{zone ? fmt(zone.pickups) : '…'}</span>
                  <span className={styles.boxText}>
                    {unit} · {period}
                  </span>
                </div>
                {zone && (
                  <span className={styles.levelLine}>
                    <Swatch color={levelColor(zoneLevel(zone.pickups, max))} />
                    {LEVEL_NAMES[zoneLevel(zone.pickups, max)]}
                  </span>
                )}
                {zone && (
                  <PixelLink size="sm" to={`/taxi/demand?zone=${zone.location_id}`}>
                    See demand
                  </PixelLink>
                )}
              </>
            )}
          </Panel>

          <Panel padding={14} gap={14}>
            <Caps>Top zones</Caps>
            {empty && <span className={styles.subtitle}>No data in this window yet.</span>}
            {(empty ? [] : (rows ?? [])).slice(0, 5).map((z) => (
              <PixelButton
                key={z.location_id}
                size="sm"
                active={z.location_id === selected}
                aria-pressed={z.location_id === selected}
                className={styles.zoneRow}
                onClick={() => setSelected(z.location_id)}
              >
                <span className={styles.zoneRowName}>{z.zone}</span>
                <span>{fmt(z.pickups)}</span>
              </PixelButton>
            ))}
            {zones.isPending && <span className={styles.subtitle}>Loading…</span>}
          </Panel>
        </div>
      </div>

      <Footnote>
        {forecast
          ? 'Next hour: the demand model\'s prediction per zone for the current hour.'
          : 'Pickups from the trip records, counted per completed hour.'}
      </Footnote>
      <FlightAlert />
    </>
  )
}

// ---------- flight alert (toast) ----------

const ALERT_MINUTES = 15
// Flights the driver already dismissed (kept while the app is open).
const dismissed = new Set<string>()
const flightKey = (flight: Flight) => `${flight.icao24}:${flight.last_seen_ts}`

/** Pops up when the next flight lands at JFK within 15 minutes. */
function FlightAlert() {
  const { now } = useClock()
  const flights = useFlightsLandingSoon(60)
  const navigate = useNavigate()
  const [, rerender] = useState(0)

  const soon = (flights.data ?? []).filter((flight) => minutesUntil(flight, now) <= ALERT_MINUTES)
  const next = soon.find((flight) => !dismissed.has(flightKey(flight)))
  if (!next) return null

  const minutes = minutesUntil(next, now)
  return (
    <div className={styles.toast} role="status">
      <PixelIcon name="plane" />
      <div className={styles.stack} style={{ gap: 8 }}>
        <span className={styles.boxLabel}>FLIGHT INBOUND</span>
        <span className={styles.boxText}>
          {next.callsign?.trim() || next.icao24} lands at JFK in {minutes} min
          {next.dep_airport ? ` · from ${next.dep_airport}` : ''}
        </span>
        <div className={styles.toastActions}>
          <PixelButton size="sm" onClick={() => navigate('/taxi/map/flights')}>
            See flights
          </PixelButton>
          <PixelButton
            size="sm"
            onClick={() => {
              // OK = "seen": silence every flight already in the window, alert again for new ones.
              soon.forEach((flight) => dismissed.add(flightKey(flight)))
              rerender((n) => n + 1)
            }}
          >
            OK
          </PixelButton>
        </div>
      </div>
    </div>
  )
}

// ---------- Flights ----------

// Start minute of each 10-minute bar on the landings chart (next 60 minutes).
const SLOTS = [0, 10, 20, 30, 40, 50]

/** Flights landing in the next 60 minutes (flights-landing-soon), as totals, a 10-minute chart and a table. */
export function MapFlights() {
  const { now } = useClock()
  const flights = useFlightsLandingSoon(60)
  const list = flights.data ?? []
  const first = list[0]

  const columns: BlockColumn[] = SLOTS.map((slot) => {
    const count = list.filter((flight) => {
      const minutes = (flight.last_seen_ts - now.getTime()) / MINUTE_MS
      return minutes >= slot && minutes < slot + 10
    }).length
    return {
      key: String(slot),
      stacks: [{ value: count, color: 'var(--c-accent)', title: `+${slot} to +${slot + 10} min: ${flightsText(count)}` }],
      label: (
        <span className={styles.axisLabel}>
          <span>+{slot}</span>
          <span>{flightsText(count)}</span>
        </span>
      ),
    }
  })

  const loading = flights.isPending ? '…' : flights.isError ? '—' : undefined

  return (
    <>
      <div className={styles.between}>
        <SegmentedLinks label="Map view" size="lg" links={MAP_TABS} />
      </div>

      {flights.isError && <p className={styles.lead}>Flights could not be loaded: {flights.error.message}</p>}

      <div className={styles.pair}>
        <Panel tone="accent" padding="22px 24px" gap={12} className={styles.forecastBox}>
          <span className={styles.boxLabel}>NEXT 60 MIN</span>
          <div className={styles.bigLine} style={{ gap: 16 }}>
            <span className={styles.numberL}>{loading ?? fmt(list.length)}</span>
            <span className={styles.bigText}>{list.length === 1 ? 'flight lands' : 'flights land'} at JFK</span>
          </div>
        </Panel>
        <Panel padding="22px 24px" gap={12} className={styles.lastBox}>
          <span className={`${styles.boxLabel} ${styles.muted}`}>NEXT LANDING</span>
          <span className={styles.number}>{loading ?? (first ? `${minutesUntil(first, now)} min` : '—')}</span>
          <span className={styles.boxText}>
            {first
              ? `${first.callsign?.trim() || first.icao24} · from ${first.dep_airport ?? 'unknown'}`
              : loading
                ? 'flights'
                : 'no flight in the next hour'}
          </span>
        </Panel>
      </div>

      <Panel padding={22} gap={14}>
        <span className={styles.boxText}>Landings per 10 minutes</span>
        <BlockChart label="Flights landing at JFK per 10 minutes, next hour" columns={columns} height={190} max={Math.max(12, ...columns.map((c) => c.stacks[0].value))} />
      </Panel>

      <Panel padding="16px 18px" gap={0}>
        <table className={styles.table}>
          <thead>
            <tr>
              <th>LANDS</th>
              <th>FLIGHT</th>
              <th>FROM</th>
              <th className={styles.right}>LANDS AT</th>
            </tr>
          </thead>
          <tbody>
            {list.map((flight) => (
              <tr key={flightKey(flight)}>
                <td>+{minutesUntil(flight, now)} min</td>
                <td className={styles.cellStrong}>{flight.callsign?.trim() || flight.icao24}</td>
                <td className={styles.cellStrong}>{flight.dep_airport ?? 'unknown'}</td>
                <td className={styles.right}>{formatJfkClock(flight.last_seen_ts)}</td>
              </tr>
            ))}
            {!flights.isPending && list.length === 0 && (
              <tr>
                <td colSpan={4} className={styles.muted}>
                  No flights landing in the next hour.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </Panel>

      <Footnote>Flights from the live flight feed; landing time = last seen near JFK, New York local time.</Footnote>
    </>
  )
}
