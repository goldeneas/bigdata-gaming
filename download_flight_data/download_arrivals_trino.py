"""Download airport arrivals from the OpenSky Trino database into CSV files.

Example:
    python download_arrivals_trino.py --start 2023-01-01

Output (one CSV per 2 days, in folders Spark can read as partitions):
    data/opensky_trino_arrivals/airport=KJFK/year=2025/month=01/2025-01-01_2025-01-02.csv

How the Trino database shapes this script:
  * Login: username/password in pyopensky's settings.conf (or the OPENSKY_USERNAME /
    OPENSKY_PASSWORD environment variables), see the README.
  * flights_data4 is split into days (the `day` column = the UTC day of lastseen), so a
    query that filters on `day` only reads those days. We ask for one month per query:
    small enough for the performance rules (2 queries at a time, 100 GB scan limit),
    and ~47 queries for 2023-2026 instead of ~1,400.
  * Our account only has rows from 2023-01-01. Days before that exist but are empty.
  * A file holds the flights whose lastSeen is in its 2 days, the same as the old REST
    API files with the same name (checked: identical, value by value).
  * Chunks with 0 flights are NOT written (known outages, or days OpenSky hasn't
    processed yet), so running the same command again retries them.
"""
from __future__ import annotations

import argparse
import csv
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from pyopensky.trino import Trino

# Columns written to each CSV, in this order. The *_utc columns are the same Unix
# timestamps as readable UTC dates.
FIELDS = [
    "icao24",                            # aircraft transponder address (hex)
    "callsign",                          # flight callsign, e.g. DAL9889
    "estDepartureAirport",               # where the flight probably came from (ICAO)
    "estArrivalAirport",                 # the airport we asked for
    "firstSeen", "lastSeen",             # Unix seconds, UTC; lastSeen ~ landing time
    "firstSeen_utc", "lastSeen_utc",     # the same times as YYYY-MM-DDTHH:MM:SSZ
    "estDepartureAirportHorizDistance",  # metres from the departure airport when first seen
    "estDepartureAirportVertDistance",
    "estArrivalAirportHorizDistance",    # metres from the arrival airport when last seen
    "estArrivalAirportVertDistance",
    "departureAirportCandidatesCount",   # how many airports OpenSky considered
    "arrivalAirportCandidatesCount",
]

# flights_data4 column -> CSV column (the *_utc columns are added by write_csv()).
COLUMNS = {
    "icao24": "icao24",
    "callsign": "callsign",
    "estdepartureairport": "estDepartureAirport",
    "estarrivalairport": "estArrivalAirport",
    "firstseen": "firstSeen",
    "lastseen": "lastSeen",
    "estdepartureairporthorizdistance": "estDepartureAirportHorizDistance",
    "estdepartureairportvertdistance": "estDepartureAirportVertDistance",
    "estarrivalairporthorizdistance": "estArrivalAirportHorizDistance",
    "estarrivalairportvertdistance": "estArrivalAirportVertDistance",
    "departureairportcandidatescount": "departureAirportCandidatesCount",
    "arrivalairportcandidatescount": "arrivalAirportCandidatesCount",
}


def log(message: str) -> None:
    """Print a timestamped progress message."""
    print(time.strftime("%H:%M:%S"), message, file=sys.stderr, flush=True)


# --------------------------------------------------------------------------------------
# Helpers for dates and files
# --------------------------------------------------------------------------------------

def months(start: date, end: date):
    """(first day, last day) of every month touching [start, end], clipped to it."""
    first = start.replace(day=1)
    while first <= end:
        next_month = (first.replace(day=28) + timedelta(days=4)).replace(day=1)
        yield max(first, start), min(next_month - timedelta(days=1), end)
        first = next_month


def two_day_chunks(start: date, end: date):
    """Split [start, end] into chunks of at most 2 days that never cross a month boundary.

    Keeping each chunk inside one month means every file belongs in one month folder.
    """
    day = start
    while day <= end:
        first_of_next_month = (day.replace(day=28) + timedelta(days=4)).replace(day=1)
        last = min(day + timedelta(days=1), first_of_next_month - timedelta(days=1), end)
        yield day, last
        day = last + timedelta(days=1)


def unix_seconds(day: date) -> int:
    """Midnight UTC at the start of `day`, as Unix seconds."""
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())


def utc_text(timestamp) -> str:
    """Unix seconds -> '2025-01-01T12:00:00Z' (empty string if missing)."""
    if not timestamp:
        return ""
    return datetime.fromtimestamp(timestamp, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def output_path(out_dir: str, airport: str, first: date, last: date) -> Path:
    """data/opensky_trino_arrivals/airport=KJFK/year=2025/month=01/2025-01-01_2025-01-02.csv"""
    return (Path(out_dir) / f"airport={airport}" / f"year={first:%Y}" / f"month={first:%m}"
            / f"{first}_{last}.csv")


def write_csv(path: Path, flights: list[dict]) -> None:
    """Write one chunk. It is written to a .part file first and renamed at the end, so an
    interrupted run never leaves a half-written .csv that would be skipped on resume."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".part")
    with temp.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        writer.writeheader()
        for flight in flights:
            flight["callsign"] = (flight.get("callsign") or "").strip()  # padded with spaces
            flight["firstSeen_utc"] = utc_text(flight.get("firstSeen"))
            flight["lastSeen_utc"] = utc_text(flight.get("lastSeen"))
            writer.writerow(flight)
    temp.replace(path)


# --------------------------------------------------------------------------------------
# Trino
# --------------------------------------------------------------------------------------

def query_month(trino: Trino, airport: str, first: date, last: date) -> list[dict]:
    """All arrivals at `airport` whose lastseen is between `first` and `last` (whole days).
    Plain SQL, so firstseen/lastseen come back as Unix seconds like in the CSVs.
    Only the small columns: the `track` arrays are never read."""
    sql = f"""
    SELECT {", ".join(COLUMNS)}
    FROM flights_data4
    WHERE day >= {unix_seconds(first)}
      AND day <  {unix_seconds(last + timedelta(days=1))}
      AND estarrivalairport = '{airport}'
    ORDER BY lastseen, icao24, firstseen
    """
    # (icao24, firstseen as tie-breakers: flights landing in the same second would
    # otherwise come back in a random order, and a rerun would give different files.)
    # cached=False: no second copy in pyopensky's cache folder, and a rerun asks again.
    df = trino.query(sql, cached=False).rename(columns=COLUMNS)
    # pandas' missing values -> None, which csv writes as an empty cell.
    return df.astype(object).where(df.notna(), None).to_dict("records")


# --------------------------------------------------------------------------------------
# Main program
# --------------------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--airport", default="KJFK",
                        help="ICAO airport code (default: KJFK)")
    parser.add_argument("--start", default=date(2023, 1, 1), type=date.fromisoformat,
                        help="first day, YYYY-MM-DD, UTC (default: 2023-01-01)")
    parser.add_argument("--end", default=None, type=date.fromisoformat,
                        help="last day, inclusive, YYYY-MM-DD, UTC (default: yesterday)")
    parser.add_argument("--out", default="data/opensky_trino_arrivals",
                        help="output folder (default: data/opensky_trino_arrivals)")
    args = parser.parse_args()

    # The airport goes into the SQL text, so only accept real ICAO codes.
    if not re.fullmatch(r"[A-Z0-9]{4}", args.airport):
        parser.error(f"--airport {args.airport!r} is not an ICAO code like KJFK")
    # Arrivals only exist up to yesterday (OpenSky fills them with a nightly batch job).
    yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
    end = min(args.end or yesterday, yesterday)

    trino = Trino()
    total = 0
    for first, last in months(args.start, end):
        chunks = [(a, b, output_path(args.out, args.airport, a, b))
                  for a, b in two_day_chunks(first, last)]
        if all(path.exists() for _, _, path in chunks):
            continue                      # month already done in an earlier run

        flights = query_month(trino, args.airport, first, last)
        written = empty = 0
        for a, b, path in chunks:
            if path.exists():
                continue
            low, high = unix_seconds(a), unix_seconds(b + timedelta(days=1))
            chunk = [f for f in flights if low <= f["lastSeen"] < high]
            if not chunk:
                empty += 1
                log(f"{args.airport} {a}..{b}: no flights, not written (rerun to retry)")
                continue
            write_csv(path, chunk)
            written += len(chunk)
        total += written
        log(f"{args.airport} {first:%Y-%m}: {len(flights)} arrivals, {written} written"
            + (f", {empty} empty chunks" if empty else ""))

    log(f"finished, {total} arrivals written to {args.out}")


if __name__ == "__main__":
    main()
