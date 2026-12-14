from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Optional


@dataclass(frozen=True)
class TaxiZone:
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


TAXI_ZONES = _load_zones()

NYC_BOROUGHS = (
    "Bronx",
    "Brooklyn",
    "Manhattan",
    "Queens",
    "Staten Island",
)

_BOROUGHS_BY_NAME = {borough.casefold(): borough for borough in NYC_BOROUGHS}

ZONE_IDS_BY_BOROUGH = {
    borough: tuple(
        zone.id for zone in TAXI_ZONES.values() if zone.borough == borough
    )
    for borough in NYC_BOROUGHS
}


def resolve_borough(name: str) -> Optional[str]:
    return _BOROUGHS_BY_NAME.get(name.strip().casefold())
