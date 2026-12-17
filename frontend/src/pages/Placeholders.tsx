// Temporary pages: screens that later steps build.
import { PixelLink } from '../components/controls'
import { Caps, Footnote, Panel } from '../components/ui'
import styles from './pages.module.css'

/** Stand-in for a screen that a later step builds. */
export function Placeholder({ title, step }: { title: string; step: number }) {
  return (
    <>
      <h1 className={styles.title}>{title}</h1>
      <Panel padding="22px 24px">
        <Caps>Coming in step {step}</Caps>
        <p className={styles.body}>This screen is built in step {step} of the plan.</p>
      </Panel>
      <Footnote>x = value from live data</Footnote>
    </>
  )
}


/** Stand-in for the Home screen until step 5. */
export function TemporaryHome() {
  return (
    <div className={styles.temporaryHome}>
      <h1 className={styles.title}>JFK taxi demand</h1>
      <Panel padding="22px 24px" gap={18}>
        <Caps>Home screen comes in step 5</Caps>
        <div style={{ display: 'flex', gap: 14, flexWrap: 'wrap' }}>
          <PixelLink to="/taxi">Taxi mode</PixelLink>
          <PixelLink to="/analytics">Analytics</PixelLink>
          <PixelLink to="/dev/components">Components</PixelLink>
          <PixelLink to="/dev/data">Data check</PixelLink>
        </div>
      </Panel>
    </div>
  )
}
