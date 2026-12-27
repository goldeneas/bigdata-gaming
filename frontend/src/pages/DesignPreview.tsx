// Developer page (/dev/components): every pixel component with sample values,
// to check them against the Figma frames. Not linked from the UI.
import { useState } from 'react'
import { BlockChart, HeatGrid, type BlockColumn, type HeatCell, type HeatRow } from '../components/charts'
import { PixelButton, Segmented } from '../components/controls'
import { PIXEL_ICONS, type PixelIconName } from '../components/pixelIcons'
import { Caps, Footnote, Legend, Panel, PixelIcon, StatTile, Tag } from '../components/ui'
import { LEVEL_NAMES, levelOf } from '../lib/levels'
import styles from './pages.module.css'

const DAYS = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun']

// Sample "pickups per hour" with a morning and an evening peak.
function sample(day: number, hour: number): number {
  const peaks = Math.exp(-((hour - 9) ** 2) / 8) + 1.3 * Math.exp(-((hour - 17) ** 2) / 10)
  return Math.round(15 + 120 * peaks * (day >= 5 ? 0.8 : 1) + 10 * Math.sin(day * 7 + hour))
}

// Pretend it is Tuesday 16:30: Tue 17:00 is the forecast, later hours are "not yet".
const NOW_DAY = 1
const NOW_HOUR = 16

function sampleRows(): HeatRow[] {
  return DAYS.map((day, d) => ({
    key: day,
    label: day,
    cells: Array.from({ length: 24 }, (_, hour): HeatCell => {
      const key = `${day}-${hour}`
      const time = `${day} ${String(hour).padStart(2, '0')}:00`
      const value = sample(d, hour)
      if (d > NOW_DAY || (d === NOW_DAY && hour > NOW_HOUR + 1)) return { key, state: 'future', label: `${time} · not yet` }
      if (d === NOW_DAY && hour === NOW_HOUR + 1)
        return { key, state: 'forecast', level: levelOf(value, 180), label: `${time} · forecast ${value} pickups` }
      return { key, state: 'value', level: levelOf(value, 180), label: `${time} · ${value} pickups` }
    }),
  }))
}

const ROWS = sampleRows()

const PERIODS = [
  { value: '7d', label: '7 days' },
  { value: '30d', label: '30 days' },
  { value: '1y', label: '1 year' },
  { value: 'all', label: 'All' },
] as const

export default function DesignPreview() {
  const [selected, setSelected] = useState<HeatCell>(ROWS[NOW_DAY].cells[NOW_HOUR])
  const [period, setPeriod] = useState<(typeof PERIODS)[number]['value']>('7d')
  const [time, setTime] = useState<'live' | 'past'>('live')
  const [tab, setTab] = useState<'pickups' | 'flights'>('pickups')

  const landings: BlockColumn[] = [8, 6, 10, 4, 7, 3].map((flights, slot) => ({
    key: String(slot),
    label: `+${slot * 10}`,
    stacks: [{ value: flights, color: slot < 3 ? 'var(--c-accent)' : 'var(--c-empty)', title: `${flights} flights` }],
  }))

  const paired: BlockColumn[] = Array.from({ length: 24 }, (_, hour) => ({
    key: String(hour),
    label: hour % 3 === 0 ? String(hour).padStart(2, '0') : '',
    stacks: [
      { value: Math.round(sample(2, hour - 1) / 12), color: 'var(--c-empty)', title: `${hour}:00 flights` },
      { value: Math.round(sample(2, hour) / 12), color: 'var(--c-accent)', title: `${hour}:00 pickups` },
    ],
  }))

  return (
    <>
      <div className={styles.between}>
        <h1 className={styles.title}>Components</h1>
        <Segmented label="Period" size="sm" options={PERIODS} value={period} onChange={setPeriod} />
      </div>

      <div className={styles.row}>
        <Panel tone="accent" padding="22px 24px" className={styles.grow}>
          <span style={{ fontSize: 'var(--fs-s)' }}>NEXT HOUR · FORECAST</span>
          <div style={{ display: 'flex', alignItems: 'center', gap: 16 }}>
            <span className={styles.big}>142</span>
            <span style={{ fontSize: 22, maxWidth: 240 }}>pickups expected at the JFK taxi rank</span>
          </div>
          <Tag>{LEVEL_NAMES[4]}</Tag>
          <span style={{ fontSize: 19 }}>Usually right within ±18 · 9 flights land before then</span>
        </Panel>
        <div style={{ width: 300 }}>
          <StatTile size="lg" label="LAST HOUR · ACTUAL" value="128" sub="pickups · +12% vs the average Fri 12:00 (114)" />
        </div>
      </div>

      <Panel gap={18}>
        <div className={styles.between}>
          <div className={styles.stack} style={{ gap: 6 }}>
            <span style={{ fontSize: 'var(--fs-m)' }}>PICKUPS PER HOUR</span>
            <span style={{ fontSize: 17, color: 'var(--c-text-muted)' }}>Past weeks from trip records. Tap an hour.</span>
          </div>
          <div style={{ display: 'flex', alignItems: 'center', gap: 14 }}>
            <PixelButton size="icon" aria-label="Previous week" style={{ width: 50 }}>
              {'<'}
            </PixelButton>
            <span>THIS WEEK</span>
            <PixelButton size="icon" aria-label="Next week" disabled style={{ width: 50 }}>
              {'>'}
            </PixelButton>
          </div>
        </div>
        <HeatGrid label="Pickups per hour, this week" rows={ROWS} selectedKey={selected.key} onSelect={setSelected} />
        <Legend
          ramp={{ low: 'Quiet', high: 'Busy' }}
          items={[
            { label: 'Forecast', color: 'var(--c-accent)', kind: 'forecast' },
            { label: 'Not yet', kind: 'future' },
          ]}
        />
        <Panel tone="inset" padding="18px 20px" gap={10}>
          <span style={{ fontSize: 17, color: 'var(--c-text-muted)' }}>SELECTED HOUR</span>
          <span style={{ fontSize: 21 }}>{selected.label}</span>
        </Panel>
      </Panel>

      <div className={styles.row}>
        <div className={styles.grow}>
          <StatTile label="Taxi pickups" value="48 210" />
        </div>
        <div className={styles.grow}>
          <StatTile label="Flights landing" value="3 904" />
        </div>
        <div className={styles.grow}>
          <StatTile label="Forecast error" value="±18" />
        </div>
      </div>

      <div className={styles.between}>
        <Segmented
          label="Map view"
          size="lg"
          options={[
            { value: 'pickups', label: 'Pickups', icon: 'pin' },
            { value: 'flights', label: 'Flights', icon: 'plane' },
          ]}
          value={tab}
          onChange={setTab}
        />
        <Segmented
          label="Time"
          options={[
            { value: 'live', label: 'Live' },
            { value: 'past', label: 'Past' },
          ]}
          value={time}
          onChange={setTime}
        />
      </div>

      <Panel padding={22}>
        <span style={{ fontSize: 19 }}>Landings per 10 minutes</span>
        <BlockChart label="Landings per 10 minutes, next hour" columns={landings} height={190} />
      </Panel>

      <Panel padding="22px 22px 16px" gap={12}>
        <span style={{ fontSize: 19 }}>Flights landing and taxi pickups per hour of day</span>
        <BlockChart
          label="Flights landing and taxi pickups per hour of day"
          columns={paired}
          height={178}
          blockHeight={8}
          blockGap={2}
          columnGap={6}
        />
        <Legend
          items={[
            { label: 'Flights landing', color: 'var(--c-empty)' },
            { label: 'Taxi pickups', color: 'var(--c-accent)' },
          ]}
        />
      </Panel>

      <Panel>
        <Caps>Icons</Caps>
        <div style={{ display: 'flex', gap: 24, flexWrap: 'wrap', color: 'var(--c-accent-ink)' }}>
          {(Object.keys(PIXEL_ICONS) as PixelIconName[]).map((name) => (
            <span key={name} style={{ display: 'grid', justifyItems: 'center', gap: 6 }}>
              <PixelIcon name={name} title={name} />
              <span style={{ fontSize: 12, color: 'var(--c-text-muted)' }}>{name}</span>
            </span>
          ))}
        </div>
      </Panel>

      <Panel tone="inset" padding="18px 20px">
        <span style={{ fontSize: 20 }}>Pickups follow landings by about 40 minutes</span>
      </Panel>
      <Footnote>Sample values · x = value from live data</Footnote>
    </>
  )
}
