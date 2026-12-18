// Stand-in for screens that later steps build.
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

