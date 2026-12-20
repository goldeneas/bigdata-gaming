"""Flight helpers shared by the flight analytics.

A flight is *international* when its departure airport's ICAO code is known
and does not start with ``K`` (contiguous US) or ``P`` (Alaska, Hawaii and US
Pacific territories). Flights with an unknown departure airport count as
domestic.
"""

from __future__ import annotations

from typing import Any, Optional

from .hbase import HBaseTable


# Written by the kafka2hbase-flights consumer: table and column family are named
# after the topic, the row key is "<lastSeen UTC>|<icao24>" (the Kafka key).
FLIGHTS_TABLE = HBaseTable(
    name="flights",
    column_family="flights",
    columns={"dep_airport": "STRING", "last_seen_ts": "BIGINT"},
)

US_ICAO_PREFIXES = ("K", "P")


def is_international(dep_airport: Optional[str]) -> bool:
    """True for a known departure airport outside the US (see module docstring)."""
    code = (dep_airport or "").strip().upper()
    return bool(code) and not code.startswith(US_ICAO_PREFIXES)


def international_sql(column: str) -> str:
    """Spark SQL boolean expression matching is_international()."""
    code = f"UPPER(TRIM({column}))"
    return (
        f"({column} IS NOT NULL AND {code} <> '' "
        f"AND NOT ({code} LIKE 'K%' OR {code} LIKE 'P%'))"
    )


def with_origin(flight: dict[str, Any]) -> dict[str, Any]:
    """Copy of a flight record with the ``international`` flag the frontend shows."""
    return {**flight, "international": is_international(flight.get("dep_airport"))}
