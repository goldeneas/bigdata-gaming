// Pixel buttons and one-of-n button groups, as <button>s or router links.
import type { ButtonHTMLAttributes, ReactNode } from 'react'
import { NavLink, type NavLinkProps } from 'react-router-dom'
import type { PixelIconName } from './pixelIcons'
import { PixelIcon } from './ui'
import styles from './pixel.module.css'

export type ButtonSize = 'sm' | 'md' | 'lg' | 'nav' | 'icon' | 'start'

const SIZE_CLASS: Record<ButtonSize, string> = {
  sm: styles.sizeSm,
  md: styles.sizeMd,
  lg: styles.sizeLg,
  nav: styles.sizeNav,
  icon: styles.sizeIcon,
  start: styles.sizeStart,
}

/** Class names for a pixel button; shared by <button>s and router links. */
function buttonClass(size: ButtonSize, active = false, extra?: string): string {
  return [styles.button, SIZE_CLASS[size], active && styles.active, extra].filter(Boolean).join(' ')
}

interface PixelButtonProps extends ButtonHTMLAttributes<HTMLButtonElement> {
  size?: ButtonSize
  /** Selected state: yellow with the yellow bevel. */
  active?: boolean
  icon?: PixelIconName
  children?: ReactNode
}

/** A pixel-art <button> (type="button" unless told otherwise), with an optional icon. */
export function PixelButton({
  size = 'md',
  active = false,
  icon,
  className,
  children,
  type = 'button',
  ...rest
}: PixelButtonProps) {
  return (
    <button type={type} className={buttonClass(size, active, className)} {...rest}>
      {icon && <PixelIcon name={icon} />}
      {children}
    </button>
  )
}

interface PixelLinkProps extends Omit<NavLinkProps, 'className' | 'children'> {
  size?: ButtonSize
  icon?: PixelIconName
  className?: string
  children?: ReactNode
}

/** A router link drawn as a pixel button; yellow while its route is active. */
export function PixelLink({ size = 'md', icon, className, children, ...rest }: PixelLinkProps) {
  return (
    <NavLink className={({ isActive }) => buttonClass(size, isActive, className)} {...rest}>
      {icon && <PixelIcon name={icon} />}
      {children}
    </NavLink>
  )
}

// ---------- segmented ----------

export interface SegmentedOption<T extends string> {
  value: T
  label: ReactNode
  icon?: PixelIconName
  disabled?: boolean
}

interface SegmentedProps<T extends string> {
  options: readonly SegmentedOption<T>[]
  value: T
  onChange: (value: T) => void
  /** Accessible name of the group, e.g. "Display". */
  label: string
  size?: ButtonSize
  /** Stretch the buttons to fill the width (menu Night/Day). */
  fill?: boolean
}

/** One-of-n pixel buttons: Night/Day, Live/Past, 7 days/30 days/1 year/All. */
export function Segmented<T extends string>({
  options,
  value,
  onChange,
  label,
  size = 'md',
  fill = false,
}: SegmentedProps<T>) {
  return (
    <div role="group" aria-label={label} className={[styles.segmented, fill && styles.segmentedFill].filter(Boolean).join(' ')}>
      {options.map((option) => (
        <PixelButton
          key={option.value}
          size={size}
          icon={option.icon}
          active={option.value === value}
          aria-pressed={option.value === value}
          disabled={option.disabled}
          onClick={() => onChange(option.value)}
        >
          {option.label}
        </PixelButton>
      ))}
    </div>
  )
}

export interface TabLink {
  to: string
  label: ReactNode
  icon?: PixelIconName
}

/** The same look as Segmented, but each option is a route (dashboard tabs, map sub-tabs). */
export function SegmentedLinks({ links, label, size = 'md' }: { links: readonly TabLink[]; label: string; size?: ButtonSize }) {
  return (
    <nav aria-label={label} className={styles.segmented}>
      {links.map((link) => (
        <PixelLink key={link.to} to={link.to} size={size} icon={link.icon}>
          {link.label}
        </PixelLink>
      ))}
    </nav>
  )
}
