"""
Tests for stream_to_kafka.py. No Kafka needed: they use small made-up files and
a fake sender.

    python -m unittest -v test_stream_to_kafka
"""

import csv
import io
import json
import tempfile
import unittest
from datetime import date, datetime, timezone
from pathlib import Path

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq

import stream_to_kafka as s
from stream_to_kafka import shared

FLIGHT_FIELDS = list(shared.FLIGHTS_COLUMN_MAPPING)
JAN = s.Window(date(2023, 1, 1), date(2023, 1, 31))
MONTH_START, MONTH_END = s.month_bounds(2023, 1)


def unix(text: str) -> int:
    return int(datetime.fromisoformat(text).replace(tzinfo=timezone.utc).timestamp())


def make_files(root: Path):
    """One taxi month (New York wall clock times, NOT in time order, with rides from
    2022 and 2098 like the real files) and two flight files."""
    taxi_dir = root / "taxi"
    taxi_dir.mkdir()
    ny = ["2023-01-01 10:00:00",   # 15:00 UTC
          "2022-12-31 18:00:00",   # before the month (23:00 UTC Dec 31)
          "2023-01-02 01:00:00",   # 06:00 UTC Jan 2
          "2098-01-01 00:00:00",   # nonsense year, like in the TLC files
          "2023-01-01 05:00:00"]   # 10:00 UTC
    pickups = pa.array([datetime.fromisoformat(t) for t in ny], pa.timestamp("us"))
    pq.write_table(pa.table({
        "VendorID": pa.array([1, 2, 1, 2, 1], pa.int64()),
        "tpep_pickup_datetime": pickups,
        "tpep_dropoff_datetime": pickups,
        "fare_amount": pa.array([10.0, 11.5, 12.0, 13.0, 14.25]),
    }), taxi_dir / "yellow_tripdata_2023-01.parquet")

    flights_dir = root / "flights"
    folder = flights_dir / "airport=KJFK" / "year=2023" / "month=01"
    folder.mkdir(parents=True)
    files = {"2023-01-01_2023-01-02.csv": [("a1", "2023-01-01T12:00:00"), ("b2", "2023-01-02T00:30:00")],
             "2023-01-03_2023-01-04.csv": [("c3", "2023-01-03T08:00:00")]}
    for name, flights in files.items():
        with (folder / name).open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=FLIGHT_FIELDS)
            writer.writeheader()
            for icao, last_seen in flights:
                writer.writerow({"icao24": icao, "callsign": "TST1", "estArrivalAirport": "KJFK",
                                 "firstSeen": unix(last_seen) - 3600, "lastSeen": unix(last_seen),
                                 "firstSeen_utc": "", "lastSeen_utc": last_seen + "Z",
                                 "arrivalAirportCandidatesCount": 1})
    return taxi_dir, flights_dir


class FakeSender:
    def __init__(self):
        self.sent, self.flushes, self.idled = [], [], 0.0

    def send(self, dataset, key, record):
        self.sent.append((dataset, key, record))

    def flush(self):
        self.flushes.append(len(self.sent))

    def idle(self, seconds):
        self.idled += seconds


class StreamTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        shared.check_timezone_support()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.taxi_dir, self.flights_dir = make_files(self.root)
        self.sources = [s.flight_source(self.flights_dir), s.taxi_source(self.taxi_dir, False)]

    def tearDown(self):
        self.tmp.cleanup()

    def events(self, window=JAN, resume_ms=0):
        return list(s.merged_events(self.sources, window, resume_ms))

    def test_everything_is_sent_in_time_order(self):
        events = self.events()
        self.assertEqual([e.pace_ms for e in events], sorted(e.pace_ms for e in events))
        self.assertEqual(sum(e.dataset == "flights" for e in events), 3)
        self.assertEqual(sum(e.dataset == "taxi" for e in events), 5)   # nothing dropped

    def test_keys_are_the_shared_row_keys_with_the_original_row_numbers(self):
        taxi_file = self.taxi_dir / "yellow_tripdata_2023-01.parquet"
        table = shared.convert_batch(pq.read_table(taxi_file), shared.TAXI_COLUMN_MAPPING)
        expected = shared.taxi_row_keys(table.column("pickup_ts"), taxi_file.stem, 0)
        events = self.events()
        taxi = {e.key: e.record for e in events if e.dataset == "taxi"}
        self.assertEqual(set(taxi), set(expected))
        # the key still belongs to its own ride after sorting
        for key, record in taxi.items():
            row = expected.index(key)
            self.assertEqual(record["pickup_ts"], table.column("pickup_ts")[row].as_py())
            self.assertEqual(record["fare"], table.column("fare")[row].as_py())
        flight_keys = {e.key for e in events if e.dataset == "flights"}
        self.assertIn("2023-01-01T12:00:00|a1", flight_keys)
        self.assertIn("2023-01-02T00:30:00|b2", flight_keys)

    def test_rides_outside_the_month_are_sent_at_its_edges_but_keep_their_time(self):
        taxi = [e for e in self.events() if e.dataset == "taxi"]
        early = next(e for e in taxi if e.key.startswith("2022-12-31T23:00:00"))
        late = next(e for e in taxi if e.key.startswith("2098-"))
        self.assertEqual(early.pace_ms, MONTH_START)
        self.assertEqual(early.record["pickup_ts"], unix("2022-12-31T23:00:00") * 1000)
        self.assertEqual(late.pace_ms, MONTH_END - 1)
        self.assertEqual(taxi[0], early)
        self.assertEqual(taxi[-1], late)

    def test_a_shorter_window_only_sends_its_days(self):
        events = self.events(window=s.Window(date(2023, 1, 1), date(2023, 1, 1)))
        day_end = s.utc_ms(date(2023, 1, 2))
        self.assertTrue(all(MONTH_START <= e.pace_ms < day_end for e in events))
        self.assertEqual(sorted(e.key.split("|")[0] for e in events),
                         ["2022-12-31T23:00:00", "2023-01-01T10:00:00",
                          "2023-01-01T12:00:00", "2023-01-01T15:00:00",
                          "2023-01-02T00:30:00"])   # b2 lands Jan 2 but takes off Jan 1

    def test_resume_skips_the_days_already_sent(self):
        resume = s.utc_ms(date(2023, 1, 2))
        events = self.events(resume_ms=resume)
        self.assertTrue(events)
        self.assertTrue(all(e.pace_ms >= resume for e in events))
        self.assertEqual(len(events), 3)   # c3, the Jan 2 ride, the 2098 ride (b2 took off Jan 1)

    def test_flights_are_sent_at_takeoff_but_keyed_by_landing(self):
        flights = {e.key: e for e in self.events() if e.dataset == "flights"}
        b2 = flights["2023-01-02T00:30:00|b2"]
        self.assertEqual(b2.pace_ms, b2.record["first_seen_ts"])
        self.assertEqual(b2.pace_ms, unix("2023-01-01T23:30:00") * 1000)

    def test_records_are_valid_avro(self):
        for e in self.events():
            schema = fastavro.parse_schema(s.converter.DATASETS[e.dataset].schema)
            buffer = io.BytesIO()
            fastavro.schemaless_writer(buffer, schema, e.record)
            buffer.seek(0)
            back = fastavro.schemaless_reader(buffer, schema)
            # timestamp-millis comes back as a datetime: compare as milliseconds
            back = {k: int(v.timestamp() * 1000) if isinstance(v, datetime) else v
                    for k, v in back.items()}
            self.assertEqual(back, e.record)

    def test_downloaded_taxi_months_are_deleted_after_streaming(self):
        sources = [s.taxi_source(self.taxi_dir, download=True)]   # the file is "already downloaded"
        list(s.merged_events(sources, JAN))
        self.assertFalse((self.taxi_dir / "yellow_tripdata_2023-01.parquet").exists())

    def test_own_taxi_files_are_kept(self):
        list(self.events())
        self.assertTrue((self.taxi_dir / "yellow_tripdata_2023-01.parquet").exists())

    def test_a_missing_taxi_month_is_skipped(self):
        window = s.Window(date(2023, 1, 1), date(2023, 2, 28))
        events = self.events(window)
        self.assertEqual(sum(e.dataset == "taxi" for e in events), 5)

    def test_streamer_saves_progress_after_each_day_and_at_the_end(self):
        sender = FakeSender()
        progress = s.Progress(self.root / "progress.json", {"run": 1})
        streamer = s.Streamer(sender, s.Pacer(0), progress, JAN, log_every=1e9)
        self.assertTrue(streamer.run(self.events()))
        self.assertEqual(len(sender.sent), 8)
        # Jan 1 -> Jan 2 -> Jan 3 -> Jan 31 (the 2098 ride) = 3 day changes + the final flush
        self.assertEqual(len(sender.flushes), 4)
        saved = json.loads((self.root / "progress.json").read_text())
        self.assertEqual(saved, {"run": {"run": 1}, "next_day": "2023-02-01", "done": True})

    def test_stopping_keeps_the_last_finished_day(self):
        sender = FakeSender()
        progress = s.Progress(self.root / "progress.json", {"run": 1})
        streamer = s.Streamer(sender, s.Pacer(0), progress, JAN, log_every=1e9)

        def stop_on_day_3(events):
            for e in events:
                if e.pace_ms >= s.utc_ms(date(2023, 1, 3)):
                    streamer.request_stop()
                yield e

        self.assertFalse(streamer.run(stop_on_day_3(self.events())))
        self.assertEqual(progress.resume_ms(), s.utc_ms(date(2023, 1, 3)))

    def test_progress_of_another_run_starts_from_the_beginning(self):
        s.Progress(self.root / "p.json", {"start": "2023-01-01"}).save(s.utc_ms(date(2023, 1, 9)))
        self.assertEqual(s.Progress(self.root / "p.json", {"start": "2023-01-01"}).resume_ms(),
                         s.utc_ms(date(2023, 1, 9)))
        self.assertEqual(s.Progress(self.root / "p.json", {"start": "2024-01-01"}).resume_ms(), 0)


class PacerTests(unittest.TestCase):
    def test_one_hour_of_data_per_second(self):
        now = [100.0]
        pacer = s.Pacer(3600, clock=lambda: now[0])
        self.assertEqual(pacer.delay(0), 0.0)                    # first event: anchor
        self.assertAlmostEqual(pacer.delay(3_600_000), 1.0)       # one hour later -> 1 s
        now[0] += 5
        self.assertAlmostEqual(pacer.delay(3_600_000), -4.0)      # 4 s behind

    def test_speed_zero_never_waits(self):
        pacer = s.Pacer(0)
        self.assertEqual(pacer.delay(0), 0.0)
        self.assertEqual(pacer.delay(10 ** 12), 0.0)


class DateTests(unittest.TestCase):
    def test_months_and_days(self):
        self.assertEqual(s.parse_day("2023-02", end=False), date(2023, 2, 1))
        self.assertEqual(s.parse_day("2024-02", end=True), date(2024, 2, 29))
        self.assertEqual(s.parse_day("2023-12", end=True), date(2023, 12, 31))
        self.assertEqual(s.parse_day("2023-01-15", end=True), date(2023, 1, 15))


if __name__ == "__main__":
    unittest.main()
