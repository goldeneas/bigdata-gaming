// Home (Figma "A · Home"): title, animated taxi, and the two dashboards.
import { useFlightsLandingSoon } from '../api/hooks'
import { PixelLink } from '../components/controls'
import { Panel } from '../components/ui'
import { Brand, ThemeToggle } from '../layout/AppShell'
import styles from './pages.module.css'

/** "NEXT HOUR · 12 FLIGHTS": flights landing at JFK in the next 60 minutes. */
function NextHourLine() {
  const flights = useFlightsLandingSoon(60)

  let text: string
  if (flights.isPending) text = 'Next hour · … flights'
  else if (flights.isError) text = 'Next hour · flight data unavailable'
  else text = `Next hour · ${flights.data.length} ${flights.data.length === 1 ? 'flight' : 'flights'}`

  return (
    <p className={styles.homeNext} aria-live="polite">
      {text}
    </p>
  )
}

/** Landing screen at "/" (outside AppShell): links to the two dashboards. */
export default function Home() {
  return (
    <div className={styles.home}>
      <main className={styles.homeLayout}>
        <header className={styles.homeHeader}>
          <Brand>JFK · LIVE</Brand>
          <ThemeToggle />
        </header>

        <h1 className={styles.homeTitle}>JFK TAXI DEMAND</h1>
        <p className={styles.homeSubtitle}>
          Flights land, pickups follow. See how busy the taxi rank will be in the next hour.
        </p>

        <Panel padding={12} gap={0}>
          <img className={styles.homeGif} src="/assets/taxi.gif" alt="Pixel-art taxi driving past the New York skyline" />
        </Panel>

        <nav className={styles.homeStart} aria-label="Dashboards">
          <PixelLink to="/taxi" size="start" icon="demand">
            Taxi mode
          </PixelLink>
          <PixelLink to="/analytics" size="start" icon="list">
            Analytics
          </PixelLink>
        </nav>

        <NextHourLine />
      </main>
    </div>
  )
}
