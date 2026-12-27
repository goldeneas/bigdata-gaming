// Pixel-art building blocks (Figma row "A · Pixel art"): icon, panels, text,
// stat tile, tag, legend. Styles: pixel.module.css.
import { useEffect, useState, type CSSProperties, type HTMLAttributes, type ReactNode } from 'react'
import { LEVELS, levelColor } from '../lib/levels'
import { PIXEL_ICONS, type PixelIconName } from './pixelIcons'
import styles from './pixel.module.css'

// ---------- icon ----------

interface PixelIconProps {
  name: PixelIconName
  /** Rendered size in px; the art is a 32x32 grid, so multiples of 8 stay crisp. */
  size?: number
  /** Accessible name; without it the icon is decorative. */
  title?: string
  className?: string
}

/** One of the Figma pixel icons as an inline SVG, coloured with currentColor. */
export function PixelIcon({ name, size = 32, title, className }: PixelIconProps) {
  return (
    <svg
      width={size}
      height={size}
      viewBox="0 0 32 32"
      fill="currentColor"
      shapeRendering="crispEdges"
      className={className}
      role={title ? 'img' : undefined}
      aria-label={title}
      aria-hidden={title ? undefined : true}
      focusable="false"
      style={{ flex: 'none', display: 'block' }}
    >
      <path d={PIXEL_ICONS[name]} />
    </svg>
  )
}

// ---------- panels ----------

type PanelTone = 'default' | 'accent' | 'inset'

const TONE_CLASS: Record<PanelTone, string | undefined> = {
  default: undefined,
  accent: styles.panelAccent,
  inset: styles.panelInset,
}

interface PanelProps extends HTMLAttributes<HTMLElement> {
  /** default: dark panel with shadow · accent: yellow box · inset: note/readout */
  tone?: PanelTone
  /** CSS padding, e.g. "22px 24px" (Figma auto-layout values). */
  padding?: CSSProperties['padding']
  gap?: CSSProperties['gap']
  as?: 'section' | 'div' | 'aside' | 'article'
  children?: ReactNode
}

/** Box with the pixel outline; the base of most screen sections. */
export function Panel({
  tone = 'default',
  padding = 20,
  gap = 14,
  as: Element = 'section',
  className,
  style,
  children,
  ...rest
}: PanelProps) {
  return (
    <Element
      className={[styles.panel, TONE_CLASS[tone], className].filter(Boolean).join(' ')}
      style={{ padding, gap, ...style }}
      {...rest}
    >
      {children}
    </Element>
  )
}

// ---------- text ----------

/** Small muted capitals: MENU, DISPLAY, NEXT HOUR · FORECAST. */
export function Caps({ children, as: Element = 'p' }: { children: ReactNode; as?: 'p' | 'span' | 'h2' | 'h3' }) {
  return <Element className={styles.caps}>{children}</Element>
}

/** "x = value from live data" line under a screen. */
export function Footnote({ children }: { children: ReactNode }) {
  return <p className={styles.footnote}>{children}</p>
}

interface StatTileProps {
  label: ReactNode
  value: ReactNode
  /** Optional line under the number. */
  sub?: ReactNode
  /** 'md' = 28px number (Analytics tiles), 'lg' = 48px (Last hour box). */
  size?: 'md' | 'lg'
}

/** Label + big number (+ optional sub line) in a panel. */
export function StatTile({ label, value, sub, size = 'md' }: StatTileProps) {
  return (
    <Panel padding="18px 20px" gap={14}>
      <span className={styles.statLabel}>{label}</span>
      <span className={size === 'lg' ? `${styles.statValue} ${styles.statValueLarge}` : styles.statValue}>{value}</span>
      {sub && <span className={styles.statSub}>{sub}</span>}
    </Panel>
  )
}

/** Small capital label, e.g. the BUSY level on the forecast box. */
const TAG_TONE = {
  solid: undefined, // yellow text on dark: level tag on the forecast box
  outline: styles.tagOutline,
  accent: styles.tagAccent, // small yellow tag
  dark: styles.tagDark, // small dark tag
} as const

/** Small capital label; see TAG_TONE for the variants. */
export function Tag({ children, tone = 'solid' }: { children: ReactNode; tone?: keyof typeof TAG_TONE }) {
  return <span className={[styles.tag, TAG_TONE[tone]].filter(Boolean).join(' ')}>{children}</span>
}

// ---------- loading ----------

const LOADING_BLOCKS = [0, 1, 2, 3, 4, 5, 6, 7]

/** Moving pixel blocks with what is being loaded and for how long already. */
export function Loading({ children, overlay = false }: { children: ReactNode; overlay?: boolean }) {
  const [seconds, setSeconds] = useState(0)
  useEffect(() => {
    const timer = window.setInterval(() => setSeconds((value) => value + 1), 1000)
    return () => window.clearInterval(timer)
  }, [])

  return (
    <div className={overlay ? `${styles.loading} ${styles.loadingOverlay}` : styles.loading}>
      <span className={styles.loadingBlocks} aria-hidden>
        {LOADING_BLOCKS.map((block) => (
          <span key={block} style={{ animationDelay: `${block * 0.12}s` }} />
        ))}
      </span>
      <span role="status">{children}</span>
      {/* Not in the status text: screen readers would read every second aloud. */}
      <span className={styles.loadingTime} aria-hidden>
        {seconds < 2 ? '\u00a0' : `${seconds} s · the first time takes longer`}
      </span>
    </div>
  )
}

// ---------- legend ----------

export type SwatchKind = 'fill' | 'forecast' | 'future' | 'outline'

/** Legend colour square; `kind` mirrors the heat-grid cell styles. */
export function Swatch({ color, kind = 'fill' }: { color?: string; kind?: SwatchKind }) {
  const kindClass = { fill: undefined, forecast: styles.swatchForecast, future: styles.swatchFuture, outline: styles.swatchOutline }[kind]
  return <span aria-hidden className={[styles.swatch, kindClass].filter(Boolean).join(' ')} style={{ background: color }} />
}

/** Five ramp swatches between two labels: "Few ▮▮▮▮▮ Many pickups". */
export function RampSwatches({ low, high }: { low: ReactNode; high: ReactNode }) {
  return (
    <span className={styles.ramp}>
      <span>{low}</span>
      {LEVELS.map((level) => (
        <Swatch key={level} color={levelColor(level)} />
      ))}
      <span>{high}</span>
    </span>
  )
}

export interface LegendItem {
  label: ReactNode
  color?: string
  kind?: SwatchKind
}

interface LegendProps {
  items?: readonly LegendItem[]
  /** Put a ramp first, e.g. { low: 'Quiet', high: 'Busy' }. */
  ramp?: { low: ReactNode; high: ReactNode }
}

/** Chart/map legend: optional level ramp first, then labelled swatches. */
export function Legend({ items = [], ramp }: LegendProps) {
  return (
    <ul className={styles.legend}>
      {ramp && (
        <li>
          <RampSwatches low={ramp.low} high={ramp.high} />
        </li>
      )}
      {items.map((item, index) => (
        <li key={index} className={styles.legendItem}>
          <Swatch color={item.color} kind={item.kind} />
          <span>{item.label}</span>
        </li>
      ))}
    </ul>
  )
}
