"""NYC TLC taxi zones (LocationID -> borough/zone), loaded from the bundled
``resources/taxi_zone_lookup.csv``. The frontend ships the same table in
``frontend/src/data/taxiZones.json``. JFK Airport is LocationID 132.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class TaxiZone:
    """One row of the TLC zone lookup table."""

    id: int
    borough: str
    zone: str
    service_zone: str


def _load_zones() -> dict[int, TaxiZone]:
    path = Path(__file__).resolve().parent / "resources" / "taxi_zone_lookup.csv"
    with path.open(encoding="utf-8", newline="") as file:
        return {
            int(row["LocationID"]): TaxiZone(
                id=int(row["LocationID"]),
                borough=row["Borough"],
                zone=row["Zone"],
                service_zone=row["service_zone"],
            )
            for row in csv.DictReader(file)
        }


# All 265 lookup rows, keyed by LocationID, including the rows outside the
# five boroughs: 1 Newark Airport (borough "EWR"), 264 "Unknown" and
# 265 "Outside of NYC".
TAXI_ZONES = _load_zones()

# The five boroughs; busiest-pickup-zones reports only zones inside them
# (262 zones), which leaves out those three.
NYC_BOROUGHS = (
    "Bronx",
    "Brooklyn",
    "Manhattan",
    "Queens",
    "Staten Island",
)
