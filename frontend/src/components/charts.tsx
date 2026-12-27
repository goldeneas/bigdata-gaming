// Pixel charts: block bars and the weekday x hour heat grid.
import type { ReactNode } from 'react'
import { levelColor, type Level } from '../lib/levels'
import styles from './pixel.module.css'

export interface BlockStack {
  value: number
  color: string
  /** Tooltip / accessible text for this stack, e.g. "17:00 · 42 pickups". */
  title?: string
  /** A second value drawn as one outlined block at its height (forecast vs actual). */
  marker?: { value: number; color: string }
}

export interface BlockColumn {
  key: string
  /** One stack per series; two for the paired landings-vs-pickups chart. */
  stacks: readonly BlockStack[]
  /** Axis label under the column (leave empty to skip). */
  label?: ReactNode
}

interface BlockChartProps {
  columns: readonly BlockColumn[]
  /** Height of the bar area in px. */
  height: number
  blockHeight?: number
  blockGap?: number
  columnGap?: number
  stackGap?: number
  /** Value that fills the full height; defaults to the largest value. */
  max?: number
  /** Summary for screen readers, e.g. "Landings per 10 minutes for the next hour". */
  label: string
}

/**
 * Bars made of stacked pixel blocks (Figma: 12px blocks with a 4px gap on the
 * landings chart, 8px blocks with a 2px gap on the paired chart). A non-zero
 * value always shows at least one block.
 */
export function BlockChart({
  columns,
  height,
  blockHeight = 12,
  blockGap = 4,
  columnGap = 14,
  stackGap = 2,
  max,
  label,
}: BlockChartProps) {
  const step = blockHeight + blockGap
  const maxBlocks = Math.max(1, Math.floor((height + blockGap) / step))
  const top =
    max ??
    Math.max(0, ...columns.flatMap((column) => column.stacks.flatMap((stack) => [stack.value, stack.marker?.value ?? 0])))
  const blocksFor = (value: number) =>
    value > 0 && top > 0 ? Math.max(1, Math.round((Math.min(value, top) / top) * maxBlocks)) : 0
  const hasLabels = columns.some((column) => column.label !== undefined)

  return (
    <figure className={styles.chart} style={{ margin: 0 }} aria-label={label} role="img">
      <div className={styles.chartBars} style={{ height, gap: columnGap }}>
        {columns.map((column) => (
          <div key={column.key} className={styles.chartColumn} style={{ gap: stackGap }}>
            {column.stacks.map((stack, index) => {
              const blocks = blocksFor(stack.value)
              const markerBlock = stack.marker ? blocksFor(stack.marker.value) : 0
              return (
                <div
                  key={index}
                  className={styles.chartStack}
                  title={stack.title}
                  style={{
                    // The blocks are one repeating gradient, as tall as the bar, at the bottom of the column.
                    background: `repeating-linear-gradient(to top, ${stack.color} 0 ${blockHeight}px, transparent ${blockHeight}px ${step}px) bottom / 100% ${blocks ? blocks * step - blockGap : 0}px no-repeat`,
                  }}
                >
                  {markerBlock > 0 && (
                    <span
                      className={styles.chartMarker}
                      style={{
                        bottom: (markerBlock - 1) * step,
                        height: blockHeight,
                        boxShadow: `inset 0 0 0 3px ${stack.marker?.color}`,
                      }}
                    />
                  )}
                </div>
              )
            })}
          </div>
        ))}
      </div>
      {hasLabels && (
        <div className={styles.chartAxis} style={{ gap: columnGap }} aria-hidden>
          {columns.map((column) => (
            <span key={column.key}>{column.label}</span>
          ))}
        </div>
      )}
    </figure>
  )
}

// ---------- heat grid ----------

export interface HeatCell {
  key: string
  /** 'value': a past hour · 'forecast': the predicted hour · 'future': not yet. */
  state: 'value' | 'forecast' | 'future'
  level?: Level
  /** Accessible name, e.g. "Tue 17:00 · 42 pickups". */
  label: string
}

export interface HeatRow {
  key: string
  label: string
  cells: readonly HeatCell[]
}

interface HeatGridProps {
  rows: readonly HeatRow[]
  selectedKey?: string
  onSelect?: (cell: HeatCell, row: HeatRow) => void
  /** Hour labels above the columns, every 3 hours by default. */
  hourLabelEvery?: number
  /** Accessible name of the grid. */
  label: string
}

const HOURS = Array.from({ length: 24 }, (_, hour) => hour)

/** Weekday x hour grid (7 x 24); each hour is a clickable cell. */
export function HeatGrid({ rows, selectedKey, onSelect, hourLabelEvery = 3, label }: HeatGridProps) {
  return (
    <div className={styles.heat} role="group" aria-label={label}>
      <span aria-hidden />
      {HOURS.map((hour) => (
        <span key={hour} className={styles.heatHour} aria-hidden>
          {hour % hourLabelEvery === 0 ? String(hour).padStart(2, '0') : ''}
        </span>
      ))}
      {rows.map((row) => (
        <div key={row.key} style={{ display: 'contents' }}>
          <span className={styles.heatRowLabel}>
            {row.label}
          </span>
          {row.cells.map((cell) => {
            const selected = cell.key === selectedKey
            const fill = cell.state === 'future' ? undefined : levelColor(cell.level ?? 1)
            const frame =
              cell.state === 'forecast'
                ? 'inset 0 0 0 3px var(--c-text)'
                : cell.state === 'future'
                  ? 'inset 0 0 0 2px var(--c-panel-2)'
                  : undefined
            return (
              <button
                key={cell.key}
                type="button"
                aria-label={cell.label}
                aria-pressed={selected}
                title={cell.label}
                disabled={!onSelect || cell.state === 'future'}
                className={[styles.heatCell, selected && styles.heatCellSelected].filter(Boolean).join(' ')}
                style={{ background: fill ?? 'transparent', boxShadow: frame }}
                onClick={() => onSelect?.(cell, row)}
              />
            )
          })}
        </div>
      ))}
    </div>
  )
}
