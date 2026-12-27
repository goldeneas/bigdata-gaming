// Night/Day display theme, saved in localStorage and applied as
// <html data-theme="..."> (see styles/tokens.css).
import { useSyncExternalStore } from 'react'

export type Theme = 'night' | 'day'

const STORAGE_KEY = 'jfk.theme'
const listeners = new Set<() => void>()

function readStored(): Theme {
  try {
    return localStorage.getItem(STORAGE_KEY) === 'day' ? 'day' : 'night'
  } catch {
    return 'night'
  }
}

let current: Theme = readStored()

/** Applies the saved theme; call once before the first render. */
export function initTheme(): void {
  document.documentElement.dataset.theme = current
}

/** Applies and saves a theme, and re-renders every useTheme() user. */
export function setTheme(theme: Theme): void {
  current = theme
  document.documentElement.dataset.theme = theme
  try {
    localStorage.setItem(STORAGE_KEY, theme)
  } catch {
    // Private mode etc.: the theme still applies for this visit.
  }
  listeners.forEach((listener) => listener())
}

function subscribe(listener: () => void): () => void {
  listeners.add(listener)
  return () => listeners.delete(listener)
}

/** The current theme and its setter (a tiny external store, shared app-wide). */
export function useTheme(): [Theme, (theme: Theme) => void] {
  const theme = useSyncExternalStore(subscribe, () => current)
  return [theme, setTheme]
}
