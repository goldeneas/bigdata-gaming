"""Read rows from our HBase tables (taxis / flights) and show them decoded.

Needs the cluster's Thrift server forwarded to the laptop first:
    kubectl port-forward svc/hbase-thrift 9090:9090

Examples (run from the repo root, with streaming/ or loadscripts/ venv active):
    python hbase_peek.py taxis   --start 2023-01-01 --stop 2023-01-02 -n 20
    python hbase_peek.py flights --start 2023-01-01T10 --stop 2023-01-01T12
    python hbase_peek.py taxis   --start 2023-01-01 --stop 2023-01-02 --csv day.csv -n 0

Row keys start with the UTC time ("2023-01-01T05:11:33|..."), so --start/--stop
are simply time prefixes. -n 0 = no limit (careful with taxis: ~100k rides a day).
"""
import argparse
import struct
import sys
from datetime import datetime, timezone
from pathlib import Path

import happybase
import pandas as pd

# Column names and types come from common/shared.py, the same place the
# loader and the streamer take them from.
REPO = Path(__file__).resolve().parent
for candidate in (REPO, *REPO.parents):
    if (candidate / "common" / "shared.py").exists():
        sys.path.insert(0, str(candidate / "common"))
        break
import shared  # noqa: E402

MAPPINGS = {"taxis": shared.TAXI_COLUMN_MAPPING, "flights": shared.FLIGHTS_COLUMN_MAPPING}


def column_types(table: str) -> dict:
    """taxis, taxis_kafka_test, ... -> taxi columns; flights* -> flight columns."""
    for prefix, mapping in MAPPINGS.items():
        if table.startswith(prefix):
            return {field: kind for field, kind in mapping.values()}
    raise SystemExit(f"Don't know the columns of '{table}' (expected a name starting with taxis or flights)")


def decode(raw: bytes, kind: str):
    """Undo Java's Bytes.toBytes (what the Kafka Connect HBase sink writes)."""
    if raw is None:
        return None
    if kind == "string":
        return raw.decode("utf-8", errors="replace")
    if kind == "int" and len(raw) == 4:
        return struct.unpack(">i", raw)[0]
    if kind == "double" and len(raw) == 8:
        return struct.unpack(">d", raw)[0]
    if kind in ("timestamp", "unix_seconds") and len(raw) == 8:
        ms = struct.unpack(">q", raw)[0]
        return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    return raw.hex()  # unexpected length: show the bytes instead of guessing


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("table", help="taxis, flights, or e.g. taxis_kafka_test / flights_kafka_test")
    parser.add_argument("--start", help="row key prefix to start at, e.g. 2023-01-01")
    parser.add_argument("--stop", help="row key to stop before, e.g. 2023-01-02")
    parser.add_argument("-n", type=int, default=20, help="max rows (0 = all)")
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", type=int, default=9090)
    parser.add_argument("--csv", help="also save the rows to this CSV file")
    args = parser.parse_args()

    types = column_types(args.table)
    conn = happybase.Connection(args.host, args.port, timeout=60_000)
    try:
        scan = conn.table(args.table).scan(
            row_start=args.start.encode() if args.start else None,
            row_stop=args.stop.encode() if args.stop else None,
            limit=args.n or None,
            batch_size=1000,
        )
        rows = []
        for key, cells in scan:
            row = {"row_key": key.decode()}
            for column, raw in cells.items():
                name = column.decode().split(":", 1)[1]
                row[name] = decode(raw, types.get(name, "string"))
            rows.append(row)
    finally:
        conn.close()

    df = pd.DataFrame(rows)
    if df.empty:
        print("No rows in that range.")
        return
    ordered = ["row_key"] + [c for c in types if c in df.columns]
    df = df[ordered + [c for c in df.columns if c not in ordered]]
    with pd.option_context("display.max_columns", None, "display.width", 250):
        print(df.to_string(index=False, max_rows=60))
    print(f"\n{len(df):,} rows")
    if args.csv:
        df.to_csv(args.csv, index=False)
        print(f"Saved to {args.csv}")


if __name__ == "__main__":
    main()
