// Step 1 placeholder: a style-guide page to check tokens, font and assets.
// Replaced by the router + AppShell in Steps 4-5.
import { useState } from 'react'
import { USE_MOCKS } from './config'

const SWATCHES = [
  'bg',
  'panel',
  'panel-2',
  'panel-3',
  'empty',
  'border',
  'text',
  'text-muted',
  'accent',
  'alert',
  'khaki',
  'ramp-1',
  'ramp-2',
  'ramp-3',
  'ramp-4',
  'ramp-5',
]

export default function App() {
  const [theme, setTheme] = useState<'night' | 'day'>('night')

  const toggle = () => {
    const next = theme === 'night' ? 'day' : 'night'
    document.documentElement.dataset.theme = next
    setTheme(next)
  }

  return (
    <div style={{ padding: 32, display: 'grid', gap: 32, maxWidth: 1280 }}>
      <header style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <h1 style={{ margin: 0, fontSize: 'var(--fs-display)', color: 'var(--c-accent-ink)', fontWeight: 400 }}>
          JFK TAXI DEMAND
        </h1>
        <button
          onClick={toggle}
          style={{
            border: 'var(--border) solid var(--c-border)',
            background: 'var(--c-accent)',
            color: 'var(--c-text-on-accent)',
            boxShadow: 'var(--bevel-accent)',
            padding: '10px 16px',
            cursor: 'pointer',
          }}
        >
          {theme === 'night' ? 'Day' : 'Night'}
        </button>
      </header>

      <p style={{ margin: 0, color: 'var(--c-text-muted)' }}>
        Step 1 style check · mocks {USE_MOCKS ? 'ON' : 'OFF'}
      </p>

      <section style={{ display: 'flex', flexWrap: 'wrap', gap: 12 }}>
        {SWATCHES.map((name) => (
          <div key={name} style={{ width: 96, fontSize: 12 }}>
            <div
              style={{
                height: 48,
                background: `var(--c-${name})`,
                border: 'var(--border) solid var(--c-border)',
              }}
            />
            <div style={{ marginTop: 6 }}>{name}</div>
          </div>
        ))}
      </section>

      <section
        style={{
          background: 'var(--c-panel)',
          border: 'var(--border) solid var(--c-border)',
          boxShadow: 'var(--shadow-panel)',
          padding: 24,
          display: 'grid',
          gap: 8,
        }}
      >
        <span style={{ fontSize: 'var(--fs-caps)', color: 'var(--c-text-muted)' }}>MENU</span>
        <span style={{ fontSize: 'var(--fs-l)' }}>Demand · Map · Overview</span>
        <span style={{ fontSize: 'var(--fs-num-xl)', color: 'var(--c-accent-ink)' }}>128</span>
        <span>Flights land, pickups follow. 0123456789 ±%</span>
      </section>

      <section style={{ display: 'flex', gap: 24, alignItems: 'flex-end', flexWrap: 'wrap' }}>
        <img src="/assets/taxi.gif" width={640} height={240} alt="Pixel taxi driving past the skyline" />
        <img src="/assets/skyline.png" width={240} height={180} alt="" />
        <img src="/assets/bg-taxi.png" width={320} height={180} alt="" />
      </section>
    </div>
  )
}
