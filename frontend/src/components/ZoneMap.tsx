// Pixel map of the 262 NYC taxi zones (Figma "Map / Pickups · Pixel").
//
// The zones are rasterised once at half resolution into an id grid: each zone
// is filled with a colour that encodes its LocationID, and anti-aliased pixels
// (zone edges, coastline) fail to decode and become the dark border. The grid
// drives both the painting (scaled 2x with crisp pixels) and the click lookup.
// Shapes: NYC TLC taxi_zones shapefile, reprojected to WGS84 and simplified
// (src/data/taxiZones.geo.json, loaded on demand).
import { geoMercator, geoPath, type GeoPermissibleObjects, type GeoProjection } from 'd3-geo'
import { useEffect, useRef, useState, type KeyboardEvent, type MouseEvent } from 'react'
import { ZONES_BY_ID } from '../data/zones'
import { zoneLevel } from '../lib/levels'
import { useTheme } from '../lib/theme'
import styles from './pixel.module.css'
import { Loading } from './ui'

const W = 280 // raster size; shown at 2x = 560 x 558 (Figma)
const H = 279
const SCALE = 2
const BORDER = -1

interface Raster {
  /** Zone id per pixel; 0 = water/outside, -1 = border. */
  ids: Int16Array
  projection: GeoProjection
}

// Colour code for a zone id, with a check so blended edge pixels don't decode.
const code = (id: number) => [id % 256, (id >= 256 ? 128 : 0) + ((id * 37) % 128), (id * 73 + 11) % 256]

function decode(r: number, g: number, b: number): number {
  const id = r + (g >= 128 ? 256 : 0)
  const [, g2, b2] = code(id)
  return id > 0 && g === g2 && b === b2 ? id : BORDER
}

let rasterPromise: Promise<Raster> | undefined

function loadRaster(): Promise<Raster> {
  rasterPromise ??= import('../data/taxiZones.geo.json').then(({ default: geo }) => {
    const shapes = geo as unknown as {
      features: (GeoPermissibleObjects & { properties: { LocationID: number } })[]
    }
    const projection = geoMercator().fitExtent(
      [
        [3, 3],
        [W - 3, H - 3],
      ],
      shapes as unknown as GeoPermissibleObjects,
    )
    const canvas = document.createElement('canvas')
    canvas.width = W
    canvas.height = H
    const ctx = canvas.getContext('2d', { willReadFrequently: true })!
    const path = geoPath(projection, ctx)
    for (const feature of shapes.features) {
      const [r, g, b] = code(feature.properties.LocationID)
      ctx.fillStyle = `rgb(${r} ${g} ${b})`
      ctx.beginPath()
      path(feature)
      ctx.fill()
    }
    const pixels = ctx.getImageData(0, 0, W, H).data
    const ids = new Int16Array(W * H)
    for (let i = 0; i < W * H; i++) {
      const alpha = pixels[i * 4 + 3]
      ids[i] = alpha === 0 ? 0 : alpha < 255 ? BORDER : decode(pixels[i * 4], pixels[i * 4 + 1], pixels[i * 4 + 2])
    }
    return { ids, projection }
  })
  return rasterPromise
}

/** Map labels (Figma): borough names and JFK, placed by longitude/latitude. */
const LABELS: { text: string; at: [number, number]; strong?: boolean }[] = [
  { text: 'Bronx', at: [-73.87, 40.85] },
  { text: 'Manhattan', at: [-73.985, 40.775] },
  { text: 'Queens', at: [-73.82, 40.725] },
  { text: 'Brooklyn', at: [-73.95, 40.65] },
  { text: 'Staten Island', at: [-74.15, 40.58] },
  { text: 'JFK', at: [-73.785, 40.643], strong: true },
]

/** A colour token as RGB. Assumes the token is a #rrggbb hex (as in tokens.css); anything else paints black. */
function cssColor(element: Element, name: string): [number, number, number] {
  const value = getComputedStyle(element).getPropertyValue(name).trim()
  const hex = value.startsWith('#') ? value.slice(1) : '000000'
  return [0, 2, 4].map((i) => parseInt(hex.slice(i, i + 2), 16)) as [number, number, number]
}

interface ZoneMapProps {
  /** Value (pickups) per LocationID; missing zones count as 0. */
  values: ReadonlyMap<number, number>
  selected?: number
  onSelect?: (zoneId: number) => void
  /** Accessible description of what the colours show. */
  label: string
  /** What is being loaded, shown over the map; falsy when the values are there. */
  loading?: string | false
}

/**
 * Clickable pixel map of the NYC zones, coloured by `values` on the 5-level
 * square-root ramp (zoneLevel). Used by Taxi mode · Map and Analytics · Pickups map.
 */
export function ZoneMap({ values, selected, onSelect, label, loading }: ZoneMapProps) {
  const canvasRef = useRef<HTMLCanvasElement>(null)
  const [raster, setRaster] = useState<Raster>()
  const [hovered, setHovered] = useState<number>()
  const [theme] = useTheme()

  useEffect(() => {
    let alive = true
    loadRaster().then((loaded) => alive && setRaster(loaded))
    return () => {
      alive = false
    }
  }, [])

  // Paint: zone colour by level, dark borders, light outline round the selected zone.
  // `theme` is a dependency so the colour tokens are read again after a Night/Day switch.
  useEffect(() => {
    const canvas = canvasRef.current
    if (!raster || !canvas) return
    const ctx = canvas.getContext('2d')!
    const ramp = [1, 2, 3, 4, 5].map((level) => cssColor(canvas, `--c-ramp-${level}`))
    const border = cssColor(canvas, '--c-border')
    const outline = cssColor(canvas, '--c-text')
    const max = Math.max(1, ...values.values())
    const colourOf = new Map<number, [number, number, number]>()
    const image = ctx.createImageData(W, H)
    const { ids } = raster

    for (let i = 0; i < W * H; i++) {
      const id = ids[i]
      if (id === 0) continue
      let rgb: [number, number, number]
      if (id === BORDER) rgb = border
      else if (id === selected && isEdge(ids, i, id)) rgb = outline
      else {
        let zoneRgb = colourOf.get(id)
        if (!zoneRgb) {
          zoneRgb = ramp[zoneLevel(values.get(id) ?? 0, max) - 1]
          colourOf.set(id, zoneRgb)
        }
        rgb = zoneRgb
      }
      image.data.set([...rgb, 255], i * 4)
    }
    ctx.putImageData(image, 0, 0)
  }, [raster, values, selected, theme])

  function zoneAt(event: MouseEvent<HTMLCanvasElement>): number | undefined {
    if (!raster) return undefined
    // CSS pixels -> raster pixels (the canvas is drawn at SCALE x its raster size).
    const x = Math.floor(event.nativeEvent.offsetX / SCALE)
    const y = Math.floor(event.nativeEvent.offsetY / SCALE)
    // A click on a border pixel picks the zone next to it.
    for (const [dx, dy] of [[0, 0], [1, 0], [-1, 0], [0, 1], [0, -1]]) {
      const px = x + dx
      const py = y + dy
      if (px < 0 || py < 0 || px >= W || py >= H) continue
      const id = raster.ids[py * W + px]
      if (id > 0) return id
    }
    return undefined
  }

  const hoveredZone = hovered !== undefined ? ZONES_BY_ID.get(hovered) : undefined

  // Keyboard: arrow keys step through the zones, busiest first.
  function onKeyDown(event: KeyboardEvent<HTMLCanvasElement>) {
    const step = { ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1 }[event.key]
    if (!step || !onSelect || values.size === 0) return
    event.preventDefault()
    const order = [...values.entries()].sort((a, b) => b[1] - a[1] || a[0] - b[0]).map(([id]) => id)
    const index = selected === undefined ? -1 : order.indexOf(selected)
    onSelect(order[(index + step + order.length) % order.length])
  }

  return (
    <div className={styles.map} style={{ width: W * SCALE, height: H * SCALE }}>
      <canvas
        ref={canvasRef}
        width={W}
        height={H}
        className={styles.mapCanvas}
        role="img"
        aria-label={onSelect ? `${label}. Arrow keys step through the zones, busiest first.` : label}
        tabIndex={onSelect ? 0 : undefined}
        onKeyDown={onKeyDown}
        title={hoveredZone ? `${hoveredZone.zone} · ${(values.get(hoveredZone.id) ?? 0).toLocaleString('en-US')}` : undefined}
        style={{ cursor: hovered !== undefined && onSelect ? 'pointer' : 'default' }}
        onMouseMove={(event) => setHovered(zoneAt(event))}
        onMouseLeave={() => setHovered(undefined)}
        onClick={(event) => {
          const id = zoneAt(event)
          if (id !== undefined) onSelect?.(id)
        }}
      />
      {raster &&
        LABELS.map(({ text, at, strong }) => {
          const [x, y] = raster.projection(at) ?? [0, 0]
          return (
            <span
              key={text}
              aria-hidden
              className={strong ? `${styles.mapLabel} ${styles.mapLabelStrong}` : styles.mapLabel}
              style={{ left: x * SCALE, top: y * SCALE }}
            >
              {text}
            </span>
          )
        })}
      {!raster && <span className={styles.mapLoading}>Loading map…</span>}
      {raster && loading && <Loading overlay>{loading}</Loading>}
    </div>
  )
}

/** True if pixel `i` of zone `id` touches a pixel of another zone (4-neighbourhood). */
function isEdge(ids: Int16Array, i: number, id: number): boolean {
  const x = i % W
  return (
    (x > 0 && ids[i - 1] !== id) ||
    (x < W - 1 && ids[i + 1] !== id) ||
    (i >= W && ids[i - W] !== id) ||
    (i < W * (H - 1) && ids[i + W] !== id)
  )
}
