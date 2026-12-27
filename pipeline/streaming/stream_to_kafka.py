"""
stream_to_kafka.py  (the "Python Script: converting to Avro, simulate live
streaming" box of our architecture)

What it does
------------
Replays the saved files as if they were happening live, and sends every row
to Kafka as an Avro message:

    flights  (pipeline/download_flight_data/data/opensky_trino_arrivals/*.csv) -> topic "flights"
    taxis    (TLC yellow_tripdata_YYYY-MM.parquet)                    -> topic "taxis"

1. Month by month it reads both datasets and converts them with the common
   part (../common/shared.py, through ../converter/convert_to_avro.py): the same
   field names, types, Avro schemas and row keys as the initial load.
2. It merges the two by event time (flight: firstSeen = takeoff, taxi: pickup time), so
   both topics play the same "live" timeline.
3. It waits between messages so that simulated time passes --speed times faster
   than real time (default 3600 = one hour of data per second, 0 = no waiting).
4. Key = the HBase row key as an Avro string, value = the record as Avro, both
   registered in the Schema Registry (what the Kafka Connect HBase sink and
   Spark expect).
5. After every simulated day it waits for Kafka to confirm everything and
   saves that day in a progress file, so a restart continues from there
   (resent rows have the same keys, so HBase just overwrites them).

How to run it (see README.md for the local Kafka and the Kubernetes Job)
------------------------------------------------------------------------
    python stream_to_kafka.py --dry-run 5                     # no Kafka needed
    python stream_to_kafka.py --start 2023-01-01 --end 2023-01-02 --speed 0
    python stream_to_kafka.py                                 # 2023-01 to the last flight day
"""

from __future__ import annotations

import argparse
import heapq
import json
import logging
import os
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Dict, Iterable, Iterator, List, NamedTuple, Optional, Tuple

import pyarrow as pa
import pyarrow.compute as pc

# The common part and the converter's dataset descriptions. In the repo they're in
# ../common and ../converter; in the Kubernetes pod all files are in one folder,
# where Python finds them anyway (the script's own folder comes first).
HERE = Path(__file__).resolve().parent
sys.path.insert(1, str(HERE.parent / "common"))
sys.path.insert(1, str(HERE.parent / "converter"))
import shared                      # noqa: E402
import convert_to_avro as converter  # noqa: E402


# CONFIGURATION
# Environment variables with defaults that work locally (docker-compose.yml).
# Every one of them can also be given as a command-line option.

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
# Period: YYYY-MM or YYYY-MM-DD, both included. Empty end = the last day we have flights for.
STREAM_START = os.environ.get("STREAM_START", "2023-01")
STREAM_END = os.environ.get("STREAM_END", "")
# How much faster than real time. 3600 = one hour of data per second. 0 = as fast as possible.
STREAM_SPEED = float(os.environ.get("STREAM_SPEED", "3600"))
STREAM_DATASETS = os.environ.get("STREAM_DATASETS", "flights,taxi")
# Appended to the topic names, e.g. "_test" -> flights_test / taxis_test, which the
# HBase sink doesn't read.
TOPIC_SUFFIX = os.environ.get("TOPIC_SUFFIX", "")
# 1 = download every taxi month from TLC when it's needed (the Kubernetes Job), and
# delete it again once it's streamed.
TAXI_DOWNLOAD = os.environ.get("TAXI_DOWNLOAD", "0") == "1"
PROGRESS_FILE = Path(os.environ.get("PROGRESS_FILE", HERE / "stream_progress.json"))
LOG_EVERY_SECONDS = float(os.environ.get("LOG_EVERY_SECONDS", "30"))

# The topics the HBase sink listens to (config/kafka2hbase-connector.yaml: taxis,flights).
TOPICS = {"flights": "flights", "taxi": "taxis"}

DAY_MS = 24 * 3600 * 1000

log = logging.getLogger("stream_to_kafka")


def setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)-5s %(message)s",
                        datefmt="%Y-%m-%d %H:%M:%S")
    # The Schema Registry client logs every HTTP request; we only want its problems.
    for name in ("httpx", "httpx2"):
        logging.getLogger(name).setLevel(logging.WARNING)


# TIME HELPERS

def utc_ms(day: date) -> int:
    """Midnight UTC at the start of `day`, as milliseconds since 1970."""
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp()) * 1000


def ms_text(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def parse_day(text: str, end: bool) -> date:
    """ "2023-01" -> first (or, for the end, last) day of that month; "2023-01-15" -> that day."""
    text = text.strip()
    if len(text) == 7:
        year, month = shared.parse_month(text)
        if not end:
            return date(year, month, 1)
        next_month = date(year + month // 12, month % 12 + 1, 1)
        return next_month - timedelta(days=1)
    return date.fromisoformat(text)


def last_flight_day(flights_dir: Path) -> Optional[date]:
    """The last day covered by the flight files (from the newest file's name,
    e.g. 2026-11-29_2026-11-30.csv -> 2026-11-30)."""
    files = shared.list_flight_files(flights_dir)
    if not files:
        return None
    return date.fromisoformat(files[-1].stem.split("_")[1])


@dataclass(frozen=True)
class Window:
    """The simulated period: [start_ms, end_ms) in UTC milliseconds."""
    start: date
    end: date          # included

    @property
    def start_ms(self) -> int:
        return utc_ms(self.start)

    @property
    def end_ms(self) -> int:
        return utc_ms(self.end + timedelta(days=1))

    def months(self) -> List[Tuple[int, int]]:
        return shared.months_between(f"{self.start:%Y-%m}", f"{self.end:%Y-%m}")


def month_bounds(year: int, month: int) -> Tuple[int, int]:
    """[first ms, first ms of the next month) of a month."""
    next_month = date(year + month // 12, month % 12 + 1, 1)
    return utc_ms(date(year, month, 1)), utc_ms(next_month)


# READING THE DATA AS EVENTS

class Event(NamedTuple):
    pace_ms: int       # when it's sent in the simulation (event time, clamped to its month)
    dataset: str       # "flights" / "taxi"
    key: str           # HBase row key = Kafka key
    record: dict       # Avro record, every field of the schema


@dataclass
class Source:
    """One dataset: where its files are and how to build its keys.
    The mapping, Avro schema and file reader come from convert_to_avro.DATASETS."""
    dataset: str
    spec: "converter.DatasetSpec"
    time_field: str                                        # event time field
    files_for_month: Callable[[int, int], List[Path]]
    keys: Callable[[pa.Table, Path, int], List[str]]       # (converted batch, file, first row)
    after_month: Callable[[List[Path]], None] = lambda files: None


def flight_source(flights_dir: Path) -> Source:
    return Source(
        dataset="flights",
        spec=converter.DATASETS["flights"],
        time_field="first_seen_ts",                 # sent at takeoff
        # the file names start with the first day, and a file never crosses a month
        files_for_month=lambda y, m: shared.list_flight_files(
            flights_dir, f"{y:04d}-{m:02d}", f"{y:04d}-{m:02d}"),
        keys=lambda table, path, first_row: shared.flight_row_keys(
            table.column("last_seen_ts"), table.column("icao24")),
    )


def taxi_source(taxi_dir: Path, download: bool) -> Source:
    def files_for_month(year: int, month: int) -> List[Path]:
        path = taxi_dir / shared.taxi_file_name(year, month)
        if path.exists():
            return [path]
        if download and shared.download_taxi_month(path):
            return [path]
        log.warning("[taxi] no %s in %s%s: this month is streamed without taxis",
                    path.name, taxi_dir, "" if download else " (TAXI_DOWNLOAD=1 downloads it)")
        return []

    def delete_downloads(files: List[Path]) -> None:
        # Only what this script downloaded: with TAXI_DOWNLOAD=0 the files are yours.
        if download:
            for path in files:
                path.unlink(missing_ok=True)
                log.info("[taxi] deleted %s", path.name)

    return Source(
        dataset="taxi",
        spec=converter.DATASETS["taxi"],
        time_field="pickup_ts",
        files_for_month=files_for_month,
        # row number = position in the original monthly file, so the key is the same
        # as the initial load's and the converter's
        keys=lambda table, path, first_row: shared.taxi_row_keys(
            table.column("pickup_ts"), path.stem, first_row),
        after_month=delete_downloads,
    )


def load_month(source: Source, year: int, month: int, window: Window,
               resume_ms: int = 0) -> Optional[Tuple[pa.Table, List[Path]]]:
    """One month of one dataset, converted, with its keys, sorted by send time.
    Returns (table, files), or None if there's nothing to send for that month.

    Every row of the files is kept (we decided not to drop anything), but the
    send time is clamped to the month: the taxi files contain rides from 2008 or
    2098, and those would otherwise stop (or freeze) the simulated clock. The
    record and the key keep the real time."""
    month_start, month_end = month_bounds(year, month)
    low = max(window.start_ms, month_start, resume_ms)
    high = min(window.end_ms, month_end)
    if low >= high:          # nothing of this month left (e.g. already sent before a restart)
        return None
    files = source.files_for_month(year, month)   # may download the taxi month
    if not files:
        return None

    spec = source.spec
    converter.check_files(spec, files)   # stops on another layout, warns about extra columns
    tables = []
    row_seq = 0
    for path in files:
        first_row = 0
        for batch in spec.iter_batches(path):
            table = shared.convert_batch(batch, spec.mapping)
            keys = source.keys(table, path, first_row)
            first_row += table.num_rows
            # send time: event time clamped to the month (missing time = start of the month)
            pace = pc.fill_null(table.column(source.time_field), month_start)
            pace = pc.max_element_wise(pc.min_element_wise(pace, month_end - 1), month_start)
            table = (table.append_column("__pace", pace)
                     .append_column("__key", pa.array(keys, pa.string()))
                     .append_column("__seq", pa.array(range(row_seq, row_seq + table.num_rows),
                                                      pa.int64())))
            row_seq += table.num_rows
            mask = pc.and_(pc.greater_equal(table.column("__pace"), low),
                           pc.less(table.column("__pace"), high))
            tables.append(table.filter(mask))

    if not tables:           # files without a single row
        source.after_month(files)
        return None
    table = pa.concat_tables(tables)
    del tables
    # by send time; rows with the same time stay in file order
    table = table.take(pc.sort_indices(
        table, sort_keys=[("__pace", "ascending"), ("__seq", "ascending")]))
    log.info("[%s] %04d-%02d ready: %d rows from %d file(s)",
             source.dataset, year, month, table.num_rows, len(files))
    return table, files


def table_events(dataset: str, table: pa.Table) -> Iterator[Event]:
    for batch in table.to_batches(max_chunksize=20_000):
        for row in batch.to_pylist():
            pace_ms = row.pop("__pace")
            key = row.pop("__key")
            del row["__seq"]
            yield Event(pace_ms, dataset, key, row)


def dataset_events(source: Source, window: Window, resume_ms: int) -> Iterator[Event]:
    """All months of one dataset. The next month is loaded in the background
    while the current one is streamed (a taxi month takes 1-2 minutes to read,
    convert and sort; without this the stream would pause at every month)."""
    months = window.months()
    with ThreadPoolExecutor(max_workers=1) as pool:
        def load(i: int):
            return pool.submit(load_month, source, *months[i], window, resume_ms)

        pending = load(0) if months else None
        for i in range(len(months)):
            loaded = pending.result()
            pending = load(i + 1) if i + 1 < len(months) else None
            if loaded is None:
                continue
            table, files = loaded
            del loaded
            yield from table_events(source.dataset, table)
            del table
            source.after_month(files)


def merged_events(sources: Iterable[Source], window: Window, resume_ms: int = 0) -> Iterator[Event]:
    """All datasets as one stream in send-time order. Each dataset is read lazily,
    one month at a time (a taxi month is only loaded when the merge reaches it)."""
    return heapq.merge(*(dataset_events(s, window, resume_ms) for s in sources),
                       key=lambda event: event.pace_ms)


# PACING

class Pacer:
    """Makes simulated time pass `speed` times faster than real time.
    The first event anchors both clocks; after that event X is due at
    wall_start + (X - first event) / speed."""

    def __init__(self, speed: float, clock: Callable[[], float] = time.monotonic):
        self.speed = speed
        self.clock = clock
        self.sim_start: Optional[int] = None
        self.wall_start = 0.0

    def delay(self, pace_ms: int) -> float:
        """Seconds to wait before sending this event. Negative = we're behind."""
        if self.speed <= 0:
            return 0.0
        if self.sim_start is None:
            self.sim_start, self.wall_start = pace_ms, self.clock()
            return 0.0
        due = self.wall_start + (pace_ms - self.sim_start) / 1000 / self.speed
        return due - self.clock()


# PROGRESS (RESUMING)

class Progress:
    """Remembers the first simulated day that is NOT confirmed by Kafka yet.
    Only used for the same run (period, datasets, topics): with other settings
    the run starts from its beginning (and overwrites the file), so it never
    skips days of a different period."""

    def __init__(self, path: Path, run: dict):
        self.path = path
        self.run = run

    def resume_ms(self) -> int:
        if not self.path.exists():
            return 0
        saved = json.loads(self.path.read_text())
        if saved.get("run") != self.run:
            log.warning("%s is from another run (%s): starting this one from the beginning",
                        self.path, saved.get("run"))
            return 0
        if saved.get("done"):
            log.info("Progress file says this run is already finished: nothing to do")
        return utc_ms(date.fromisoformat(saved["next_day"]))

    def save(self, next_day_ms: int, done: bool = False) -> None:
        data = {"run": self.run, "next_day": ms_text(next_day_ms)[:10], "done": done}
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(data, indent=2))
        tmp.replace(self.path)


# KAFKA

class KafkaSender:
    """confluent-kafka producer with Schema Registry Avro serializers.
    Key: Avro string (the HBase row key). Value: the dataset's Avro record.
    Subjects follow the default naming: <topic>-key / <topic>-value."""

    def __init__(self, bootstrap: str, registry_url: str, topics: Dict[str, str]):
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        self.topics = topics
        registry = SchemaRegistryClient({"url": registry_url})
        self.key_serializer = AvroSerializer(registry, json.dumps("string"))
        self.value_serializers = {
            dataset: AvroSerializer(registry, json.dumps(converter.DATASETS[dataset].schema))
            for dataset in topics}
        self.contexts = {
            dataset: (SerializationContext(topic, MessageField.KEY),
                      SerializationContext(topic, MessageField.VALUE))
            for dataset, topic in topics.items()}
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "enable.idempotence": True,   # retries never duplicate or reorder a partition
            "compression.type": "lz4",
            "linger.ms": 50,              # collect messages for 50 ms into one request
            "batch.size": 1_000_000,
        })
        # The Kafka timestamp of a message stays "now" (when it's sent), NOT the
        # 2023 event time: Kafka's time-based retention looks at that timestamp
        # and would delete the old "events" right away.
        self.errors = 0
        self.first_error = None

    def check_topics(self) -> None:
        existing = self.producer.list_topics(timeout=15).topics
        missing = [t for t in self.topics.values() if t not in existing]
        if missing:
            raise SystemExit(f"Kafka has no topic(s) {missing}. Create them first (README.md).")

    def _delivered(self, error, message) -> None:
        if error is not None:
            self.errors += 1
            self.first_error = self.first_error or error

    def send(self, dataset: str, key: str, record: dict) -> None:
        if self.errors:
            raise RuntimeError(f"{self.errors} message(s) not delivered: {self.first_error}")
        key_ctx, value_ctx = self.contexts[dataset]
        key_bytes = self.key_serializer(key, key_ctx)
        value_bytes = self.value_serializers[dataset](record, value_ctx)
        while True:
            try:
                self.producer.produce(self.topics[dataset], key=key_bytes, value=value_bytes,
                                      on_delivery=self._delivered)
                break
            except BufferError:          # local queue full: let Kafka catch up
                self.producer.poll(0.5)
        self.producer.poll(0)

    def idle(self, seconds: float) -> None:
        """Wait, but keep serving Kafka's delivery reports meanwhile."""
        end = time.monotonic() + seconds
        while (left := end - time.monotonic()) > 0:
            self.producer.poll(min(left, 1.0))

    def flush(self) -> None:
        """Wait until Kafka confirmed every message sent so far."""
        while self.producer.flush(30) > 0:
            log.info("Still waiting for Kafka to confirm messages...")
        if self.errors:
            raise RuntimeError(f"{self.errors} message(s) not delivered: {self.first_error}")


# THE SIMULATION LOOP

@dataclass
class Streamer:
    sender: "KafkaSender"
    pacer: Pacer
    progress: Progress
    window: Window
    log_every: float = LOG_EVERY_SECONDS
    stop_requested: bool = False
    counts: Dict[str, int] = field(default_factory=dict)

    def request_stop(self, *_):
        log.warning("Stop requested: finishing the current message and flushing")
        self.stop_requested = True

    def run(self, events: Iterable[Event]) -> bool:
        """Send all events. Returns True if it got to the end (False = stopped)."""
        day = None
        last_log, last_total = time.monotonic(), 0
        behind = 0.0
        for event in events:
            event_day = event.pace_ms // DAY_MS
            if day is not None and event_day != day:
                # A new simulated day: everything of the previous days is confirmed
                # by Kafka before we write that down.
                self.sender.flush()
                self.progress.save(event_day * DAY_MS)
            day = event_day
            if self.stop_requested:
                break

            wait = self.pacer.delay(event.pace_ms)
            if wait > 0:
                self.sender.idle(wait)
            behind = max(0.0, -wait)
            self.sender.send(event.dataset, event.key, event.record)
            self.counts[event.dataset] = self.counts.get(event.dataset, 0) + 1

            now = time.monotonic()
            if now - last_log >= self.log_every:
                total = sum(self.counts.values())
                # rate since the last log line (not since the start, which includes loading)
                log.info("simulated %s UTC | %s | %.0f msg/s%s", ms_text(event.pace_ms),
                         ", ".join(f"{TOPICS[d]} {n:,}" for d, n in sorted(self.counts.items())),
                         (total - last_total) / (now - last_log),
                         f" | {behind:.0f} s behind schedule" if behind >= 1 else "")
                last_log, last_total = now, total

        self.sender.flush()
        if self.stop_requested:
            log.info("Stopped. A restart continues from the last saved day.")
            return False
        self.progress.save(self.window.end_ms, done=True)
        return True


# COMMAND LINE

def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Simulate live streaming of flights and "
                                                 "taxis into Kafka (Avro)")
    parser.add_argument("--start", default=STREAM_START,
                        help="first month or day, YYYY-MM or YYYY-MM-DD (default %(default)s)")
    parser.add_argument("--end", default=STREAM_END or None,
                        help="last month or day, included (default: last day with flights)")
    parser.add_argument("--speed", type=float, default=STREAM_SPEED,
                        help="times faster than real time, 0 = no waiting (default %(default)s)")
    parser.add_argument("--datasets", nargs="+", choices=list(TOPICS),
                        default=[d.strip() for d in STREAM_DATASETS.split(",") if d.strip()],
                        help="what to stream (default: %(default)s)")
    parser.add_argument("--topic-suffix", default=TOPIC_SUFFIX,
                        help="appended to the topic names, e.g. _test")
    parser.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    parser.add_argument("--schema-registry", default=SCHEMA_REGISTRY_URL)
    parser.add_argument("--dry-run", type=int, metavar="N", default=None,
                        help="no Kafka: print the first N messages and stop")
    return parser.parse_args(argv)


def build_window(args: argparse.Namespace) -> Window:
    start = parse_day(args.start, end=False)
    if args.end:
        end = parse_day(args.end, end=True)
    else:
        end = last_flight_day(converter.FLIGHTS_DATA_DIR)
        if end is None:
            raise SystemExit(f"No flight files in {converter.FLIGHTS_DATA_DIR}: give --end.")
    if end < start:
        raise SystemExit(f"--end {end} is before --start {start}")
    return Window(start, end)


def main(argv: Optional[List[str]] = None) -> int:
    setup_logging()
    args = parse_args(argv)
    window = build_window(args)
    if "taxi" in args.datasets:
        shared.check_timezone_support()   # New York -> UTC needs the timezone database

    sources = []
    if "flights" in args.datasets:
        sources.append(flight_source(converter.FLIGHTS_DATA_DIR))
    if "taxi" in args.datasets:
        sources.append(taxi_source(converter.TAXI_DATA_DIR, TAXI_DOWNLOAD))
    topics = {d: TOPICS[d] + args.topic_suffix for d in args.datasets}

    log.info("Simulating %s to %s (UTC), %s, speed %s", window.start, window.end,
             ", ".join(f"{d} -> {t}" for d, t in topics.items()),
             "as fast as possible" if args.speed <= 0 else f"x{args.speed:g}")

    if args.dry_run is not None:
        for number, event in enumerate(merged_events(sources, window), start=1):
            print(f"\n#{number} {topics[event.dataset]}  sent at {ms_text(event.pace_ms)}")
            print(f"  key   {event.key}")
            print(f"  value {event.record}")
            if number >= args.dry_run:
                break
        return 0

    run = {"start": str(window.start), "end": str(window.end),
           "datasets": sorted(args.datasets), "topics": sorted(topics.values())}
    progress = Progress(PROGRESS_FILE, run)
    resume_ms = progress.resume_ms()
    if resume_ms:
        log.info("Continuing from %s (progress file %s)", ms_text(resume_ms)[:10], PROGRESS_FILE)
    if resume_ms >= window.end_ms:
        return 0

    sender = KafkaSender(args.bootstrap, args.schema_registry, topics)
    sender.check_topics()
    streamer = Streamer(sender, Pacer(args.speed), progress, window)
    # Kubernetes stops a pod with SIGTERM: flush what's sent and stop cleanly.
    signal.signal(signal.SIGTERM, streamer.request_stop)
    signal.signal(signal.SIGINT, streamer.request_stop)

    started = time.monotonic()
    finished = streamer.run(merged_events(sources, window, resume_ms))
    log.info("%s after %.1f minutes: %s", "Finished" if finished else "Stopped",
             (time.monotonic() - started) / 60,
             ", ".join(f"{topics[d]} {n:,}" for d, n in sorted(streamer.counts.items())) or "nothing sent")
    return 0


if __name__ == "__main__":
    sys.exit(main())
