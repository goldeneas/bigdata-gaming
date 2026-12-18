// Developer page (/dev/data): calls every API hook once and prints a summary,
// to check the backend (or the mocks) and the simulated clock. Not linked from the UI.
import { useState, type CSSProperties, type ReactNode } from 'react'
import type { UseQueryResult } from '@tanstack/react-query'
import {
  useBusiestPickupZones,
  useFlightsLandedByHour,
  useFlightsLandingSoon,
  useForecastQuality,
  useHealth,
  usePredictedDemand,
  useTaxiPickupsByHour,
} from '../api/hooks'
import { useClock } from '../clock/clockContext'
import { JFK_ZONE_ID, USE_MOCKS } from '../config'

const panel: CSSProperties = {
  background: 'var(--c-panel)',
  border: 'var(--border) solid var(--c-border)',
  boxShadow: 'var(--shadow-panel)',
  padding: 20,
}

const button: CSSProperties = {
  border: 'var(--border) solid var(--c-border)',
  background: 'var(--c-accent)',
  color: 'var(--c-text-on-accent)',
  boxShadow: 'var(--bevel-accent)',
  padding: '8px 14px',
  cursor: 'pointer',
}

/** One endpoint: loading / error / "not available" (null) / a one-line summary. */
function Row<T>({
  name,
  query,
  summary,
}: {
  name: string
  query: UseQueryResult<T>
  summary: (data: NonNullable<T>) => ReactNode
}) {
  let status: ReactNode
  if (query.isPending) status = <span style={{ color: 'var(--c-text-muted)' }}>loading…</span>
  else if (query.isError) status = <span style={{ color: 'var(--c-alert)' }}>error: {query.error.message}</span>
  else if (query.data === null) status = <span style={{ color: 'var(--c-text-muted)' }}>— not available</span>
  else status = summary(query.data as NonNullable<T>)

  return (
    <tr>
      <td style={{ padding: '6px 16px 6px 0', color: 'var(--c-accent-ink)', whiteSpace: 'nowrap' }}>{name}</td>
      <td style={{ padding: '6px 0' }}>{status}</td>
    </tr>
  )
}

/** Bare-bones clock switch, independent of the menu's, for testing `now`. */
function ClockControl() {
  const { setting, setSetting, now, nowParam } = useClock()
  const [draft, setDraft] = useState(setting.mode === 'simulated' ? setting.at : '2023-01-05T18:00:00Z')

  return (
    <section style={{ ...panel, display: 'grid', gap: 12 }}>
      <span style={{ fontSize: 'var(--fs-caps)', color: 'var(--c-text-muted)' }}>CLOCK</span>
      <div>
        Now: {now.toISOString()} · sent as <code>now</code>: {nowParam ?? '(omitted: backend real time)'}
      </div>
      <div style={{ display: 'flex', gap: 12, flexWrap: 'wrap', alignItems: 'center' }}>
        <input
          value={draft}
          onChange={(event) => setDraft(event.target.value)}
          aria-label="Simulated time (UTC, ISO 8601)"
          style={{
            font: 'inherit',
            padding: '8px 10px',
            border: 'var(--border) solid var(--c-border)',
            background: 'var(--c-panel-2)',
            color: 'var(--c-text)',
            width: 260,
          }}
        />
        <button style={button} onClick={() => setSetting({ mode: 'simulated', at: draft })}>
          Use simulated time
        </button>
        <button style={button} onClick={() => setSetting({ mode: 'real' })}>
          Use real time
        </button>
      </div>
    </section>
  )
}

export default function DataCheck() {
  const health = useHealth()
  const jfkHours = useTaxiPickupsByHour(7, JFK_ZONE_ID)
  const cityHours = useTaxiPickupsByHour(1)
  const zonesLastHour = useBusiestPickupZones({ hours: 1 })
  const zonesWeek = useBusiestPickupZones({ days: 7 })
  const soon = useFlightsLandingSoon(60)
  const landed = useFlightsLandedByHour(7)
  const forecast = usePredictedDemand()
  const quality = useForecastQuality(7)

  return (
    <div style={{ padding: 32, display: 'grid', gap: 28, maxWidth: 1100 }}>
      <h1 style={{ margin: 0, fontSize: 'var(--fs-display)', color: 'var(--c-accent-ink)', fontWeight: 400 }}>
        DATA CHECK
      </h1>
      <p style={{ margin: 0, color: 'var(--c-text-muted)' }}>
        source: {USE_MOCKS ? 'MOCK DATA' : 'backend via /api'}
      </p>

      <ClockControl />

      <section style={panel}>
        <table style={{ borderCollapse: 'collapse', width: '100%' }}>
          <tbody>
            <Row name="health" query={health} summary={(d) => `${d.status} · redis ${d.redis}`} />
            <Row
              name="pickups/hour JFK 7d"
              query={jfkHours}
              summary={(d) => {
                const last = d[d.length - 1]
                return `${d.length} hours · total ${d.reduce((s, h) => s + h.count, 0)} · last ${last?.datetime} = ${last?.count}`
              }}
            />
            <Row
              name="pickups/hour NYC 1d"
              query={cityHours}
              summary={(d) => `${d.length} hours · total ${d.reduce((s, h) => s + h.count, 0)}`}
            />
            <Row
              name="zones last hour"
              query={zonesLastHour}
              summary={(d) => `${d.length} zones · top: ${d.slice(0, 3).map((z) => `${z.zone} ${z.pickups}`).join(', ')}`}
            />
            <Row
              name="zones 7d"
              query={zonesWeek}
              summary={(d) => `${d.length} zones · top: ${d.slice(0, 3).map((z) => `${z.zone} ${z.pickups}`).join(', ')}`}
            />
            <Row
              name="flights next 60 min"
              query={soon}
              summary={(d) =>
                `${d.length} flights · ${d.filter((f) => f.international).length} international · first: ${
                  d[0] ? `${d[0].callsign} from ${d[0].dep_airport} at ${d[0].last_seen_utc}` : '—'
                }`
              }
            />
            <Row
              name="flights landed/hour 7d"
              query={landed}
              summary={(d) => `${d.length} hours · ${d.reduce((s, h) => s + h.flights, 0)} flights`}
            />
            <Row
              name="predicted demand"
              query={forecast}
              summary={(d) => {
                const jfk = d.find((z) => z.zone_id === JFK_ZONE_ID)
                return `${d.length} zones · ${d[0]?.hour_start} · JFK ${jfk?.predicted ?? '—'} (last hour ${jfk?.last_hour ?? '—'})`
              }}
            />
            <Row
              name="forecast quality 7d"
              query={quality}
              summary={(d) => `${d.hours.length} hours · MAE ${d.mae} · ${d.model}`}
            />
          </tbody>
        </table>
      </section>
    </div>
  )
}
