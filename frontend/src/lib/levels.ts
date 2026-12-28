// The 5-step demand scale shared by heat maps, the zone map and level tags.
// Colours are the --c-ramp-1..5 tokens (slate -> khaki -> yellow -> red).

export type Level = 1 | 2 | 3 | 4 | 5

export const LEVEL_NAMES: Record<Level, string> = {
  1: 'Quiet',
  2: 'Slow',
  3: 'Steady',
  4: 'Busy',
  5: 'Very busy',
}

export const LEVELS: readonly Level[] = [1, 2, 3, 4, 5]

/** Level of `value` on a scale from 0 to `max` (five equal bands). */
export function levelOf(value: number, max: number): Level {
  if (!(max > 0) || !(value > 0)) return 1
  const band = Math.ceil((Math.min(value, max) / max) * 5)
  return Math.min(5, Math.max(1, band)) as Level
}

/** CSS colour of a level; a var() so it follows the Night/Day theme. */
export function levelColor(level: Level): string {
  return `var(--c-ramp-${level})`
}

/** Level of a zone on a square-root scale: pickups are very skewed towards a few zones. */
export function zoneLevel(value: number, max: number): Level {
  return levelOf(Math.sqrt(value), Math.sqrt(max))
}
