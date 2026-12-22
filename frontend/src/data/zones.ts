// NYC TLC taxi zones, generated from src/backend/analytics/resources/taxi_zone_lookup.csv
// (same ids the backend returns as `location_id`).
import rawZones from './taxiZones.json'

export interface TaxiZone {
  id: number
  borough: string
  zone: string
  serviceZone: string
}

export const NYC_BOROUGHS = ['Bronx', 'Brooklyn', 'Manhattan', 'Queens', 'Staten Island'] as const

export const TAXI_ZONES: readonly TaxiZone[] = rawZones

export const ZONES_BY_ID: ReadonlyMap<number, TaxiZone> = new Map(
  TAXI_ZONES.map((zone) => [zone.id, zone]),
)

/** The 262 zones inside the five boroughs (what busiest-pickup-zones returns). */
export const NYC_ZONES: readonly TaxiZone[] = TAXI_ZONES.filter((zone) =>
  (NYC_BOROUGHS as readonly string[]).includes(zone.borough),
)
