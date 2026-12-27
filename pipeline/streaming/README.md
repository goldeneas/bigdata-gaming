# stream_to_kafka.py

The "Python script: converting to Avro, simulate live streaming" box of our architecture. It replays the saved flight and taxi files as if they were happening live, and sends every row to Kafka as an Avro message:

| Data | Files | Topic | Key (= HBase row key) |
|---|---|---|---|
| Flights | `pipeline/download_flight_data/data/opensky_trino_arrivals/*.csv` | `flights` | `<lastSeen UTC>\|<icao24>` |
| Taxis | TLC `yellow_tripdata_YYYY-MM.parquet` | `taxis` | `<pickup UTC>\|<file>\|<row number>` |

- It converts with the common part (`../common/shared.py`, through `../converter/convert_to_avro.py`): the same field names, types, Avro schemas and row keys as the initial load.
- Both datasets are merged by event time (flight `firstSeen` = takeoff, taxi pickup), so the two topics show the same moment. A flight is sent when it takes off, so the dashboard's "landing soon" sees it while it is in the air; its key (= HBase row key) is still its landing time `lastSeen`.
- Simulated time runs `--speed` times faster than real time (default 3600: one hour of data per second, one month in ~12 minutes; `0` = no waiting).
- After every simulated day it waits for Kafka to confirm everything and saves the day in `stream_progress.json`. A restart with the same settings continues from there; resent rows have the same key, so HBase just overwrites them.

The full guide is in the team handbook ("JFK Taxi Pipeline Handbook"). It covers an animated replay of one day, every design decision with code references, and the cluster commands.

## Setup

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r pipeline/streaming/requirements.txt
```

Keep `pipeline/common/` and `pipeline/converter/` next to `pipeline/streaming/`. Taxi files go in `pipeline/converter/data/taxi/` (or set `TAXI_DATA_DIR`), e.g.:

```powershell
mkdir pipeline/converter/data/taxi -Force
Invoke-WebRequest https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet -OutFile pipeline/converter/data/taxi/yellow_tripdata_2023-01.parquet
```

A month without a taxi file is streamed with flights only (warning in the log). With `TAXI_DOWNLOAD=1` the script downloads each month itself and deletes it after streaming it.

## Run it locally (Docker)

From this folder (`pipeline/streaming/`):

```powershell
python stream_to_kafka.py --start 2023-01-01 --end 2023-01-01 --dry-run 5   # no Kafka: print 5 messages

docker compose up -d                                                         # Kafka on :9092, Schema Registry on :8081
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic flights --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic taxis --partitions 6 --replication-factor 1

python stream_to_kafka.py --start 2023-01-01 --end 2023-01-01 --speed 0     # Finished ...: flights 505, taxis 63,027
python read_topic.py flights -n 2                                            # key + value, decoded
python stream_to_kafka.py --start 2023-01-02 --end 2023-01-03                # paced: 1 simulated hour per second

docker compose down -v                                                       # remove the local Kafka again
```

In Git Bash put `MSYS_NO_PATHCONV=1` in front of the `docker compose exec` commands (otherwise it rewrites `/opt/kafka/...` into a Windows path).

Loading a taxi month takes 1–2 minutes on Windows (reading, New York → UTC, sorting 3 million rides) before its first message. While a month streams, the next one loads in the background.

## Run it on the cluster (Kubernetes Job)

Kafka is only reachable inside the cluster. From the repo root, with our group's `KUBECONFIG` (namespace `bd-gr-07`). The full runbook, with expected output, is in the team handbook (section "Run on the cluster").

Kafka → HBase is done by the team's consumers `kafka2hbase-flights` / `kafka2hbase-taxis` (branch `feature/setup-kafka-hbase-connector-rest`, `config/Kafka2HBase/`), not by Kafka Connect. They read `flights` / `taxis` and write the HBase tables of the same name, using the Kafka key as the row key.

Already done (test runs, December): the volume `stream-work` with the flight CSVs, the ConfigMap `stream-code`, the test topics `flights_test` / `taxis_test`. Only after a code change, refresh the ConfigMap:
```bash
kubectl create configmap stream-code --from-file=pipeline/streaming/stream_to_kafka.py --from-file=pipeline/converter/convert_to_avro.py --from-file=pipeline/common/shared.py --dry-run=client -o yaml | kubectl apply -f -
kubectl get configmap stream-code -o jsonpath='{.data.stream_to_kafka\.py}' | grep first_seen_ts   # check: the takeoff version is in
```
The ConfigMap is built from your local files, so run it from a checkout that has the change (takeoff streaming: commit `03131b7`). A running pod keeps the code it started with: delete the Job and apply it again after refreshing.
(First time only: `kubectl apply -f pipeline/streaming/k8s/stream-volume.yaml`, `kubectl cp pipeline/download_flight_data/data/opensky_trino_arrivals stream-upload:/work/flights`, `kubectl delete pod stream-upload`.)

The real run:

1. Check the consumers read the real topics with the current script: `kubectl get deploy kafka2hbase-flights -o jsonpath="{.spec.template.spec.containers[0].env}"` shows `TOPIC flights`, `HBASE_TABLE flights`.
2. Create the topics `taxis` (6 partitions) and `flights` (3), replication 3, with `retention.bytes` (brokers have 10 Gi each); commands in the handbook.
3. Stage 1, one test day into the real tables: `k8s/stream-job.yaml` is set to it (`2023-01-01`, speed `3600`, `TOPIC_SUFFIX ""`). `kubectl delete job stream-to-kafka --ignore-not-found`, `kubectl apply -f pipeline/streaming/k8s/stream-job.yaml`, `kubectl logs -f job/stream-to-kafka`. Then check the day in HBase (`python tools/hbase_peek.py flights --start 2023-01-01 --stop 2023-01-02`, with `kubectl port-forward svc/hbase-thrift 9090:9090`).
4. Stage 2, the rest: `STREAM_START "2023-01-02"`, `STREAM_END ""`, delete the Job, apply again. `kubectl delete job` stops it cleanly; applying again continues from the last finished day.

## Settings

Every setting is an environment variable (used by the Job) and most also an option:

| Variable | Option | Default |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `--bootstrap` | `localhost:9092` |
| `SCHEMA_REGISTRY_URL` | `--schema-registry` | `http://localhost:8081` |
| `STREAM_START` | `--start` | `2023-01` (`YYYY-MM` or `YYYY-MM-DD`) |
| `STREAM_END` | `--end` | last day in the flight files |
| `STREAM_SPEED` | `--speed` | `3600` (`0` = no waiting) |
| `STREAM_DATASETS` | `--datasets` | `flights,taxi` |
| `TOPIC_SUFFIX` | `--topic-suffix` | empty (`_test` → `flights_test`, `taxis_test`) |
| `FLIGHTS_DATA_DIR` / `TAXI_DATA_DIR` | | `pipeline/download_flight_data/data/opensky_trino_arrivals` / `pipeline/converter/data/taxi` |
| `TAXI_DOWNLOAD` | | `0` (`1` = download from TLC, delete after streaming) |
| `PROGRESS_FILE` | | `pipeline/streaming/stream_progress.json` |
| `LOG_EVERY_SECONDS` | | `30` |
| `TAXI_SOURCE_TZ`, `READ_BATCH_SIZE` | | from `shared.py` (`America/New_York`, `50000`) |

## Tests

```powershell
cd streaming
python -m unittest -v test_stream_to_kafka
```

15 tests with small made-up files and a fake Kafka: time order, keys equal to `shared.py`'s (row numbers survive the sort), odd taxi times sent at the month's edge, shorter periods, resuming, Avro round trip, pacing, deleting downloaded months.

Checked against the local Docker Kafka (2026-12-01): 2023-01-01 gave 505 flights and 63,027 taxis in Kafka, exactly the rows in the files; all four schemas registered; keys and values decode with the Schema Registry; the paced run kept ×3600.

## Design and trade-offs

### Why a replay

The dashboard needs history (hours to years back) and what is happening right now (flights landing in the next hour). There is no live public feed for NYC taxi trips: the TLC publishes them monthly, with a delay. So we replay recorded 2023 data as a live stream, in event-time order and at a chosen speed, and the rest of the system treats it as live.

### Architecture

```mermaid
flowchart LR
    csv[(OpenSky arrivals<br/>KJFK, CSV)] --> job
    pq[(TLC yellow trips<br/>Parquet, monthly)] --> job
    job["stream_to_kafka<br/>K8s Job, ×speed"] -- "Avro, key = row key" --> kafka
    job -.-> sr[Schema Registry]
    kafka["Kafka<br/>3 brokers, RF 3<br/>flights: 3 partitions<br/>taxis: 6 partitions"] -- "poll 500" --> k2h
    k2h["kafka2hbase<br/>flights / taxis"] -.-> sr
    k2h -- "REST batch put" --> hbase[("HBase<br/>flights, taxis")]
    init[Initial load] --> hbase
    kafka -- "right now:<br/>flights landing soon" --> back[FastAPI + Spark]
    hbase -- "history:<br/>row-key range scan" --> back
    back <--> redis[(Redis cache)]
    back -- "JSON, polled every 1–5 min" --> fe[React dashboard]
```

How one message travels:

1. The streamer reads one month of flights and taxi trips, converts them with the same code as the initial load (`shared.py`) and sorts them by event time.
2. It merges both datasets into one timeline and waits until each event is due (below).
3. It serialises key and value as Avro (schemas in the Schema Registry) and sends to `flights` or `taxis`. The key is the HBase row key.
4. The `kafka2hbase` consumers read up to 500 messages, write them to HBase through its REST API, then commit the offsets.
5. The backend answers "what lands in the next hour" from the Kafka topic and everything historical from HBase. Results are cached in Redis and the dashboard polls them.

### Choices

**Replay with a speed factor.** Event `i` with event time `t_i` is sent at `w_0 + (t_i − t_0) / speed`, where `t_0` is the first event and `w_0` the moment sending started. At 3600, one simulated hour passes per real second (one month in about 12 minutes). The two datasets are merged with `heapq.merge`, so both topics follow the same clock.
- Why: reproducible and testable, and it exercises the real streaming path with real data volumes.
- Trade-off: event times are in 2023, not now. Every backend request therefore accepts a reference time `now`, and the dashboard has a replay clock that sends it.

**Flights are sent at take-off, keyed by landing.** A flight is sent at `firstSeen` (take-off), but its key, and so its HBase row key, is `lastSeen` (landing).

```mermaid
timeline
    take-off (firstSeen) : message sent to Kafka
    in the air : visible to "landing soon" once firstSeen ≤ now
    landing (lastSeen) : HBase row key
```

- Why: a dispatcher learns about a flight while it is in the air, which is what "flights landing soon" needs. The backend only shows flights with `firstSeen ≤ now`, so a replay never shows a flight before it took off.
- Trade-off: rows reach HBase hours before their row-key time, so a row key before `now` doesn't mean the flight has landed yet.

**Avro with a Schema Registry.**
- Why: compact binary messages, typed fields, and one schema shared by the initial load, the streamer, the consumers and Spark. The registry checks schema changes.
- Trade-off: one more service, and messages aren't readable with plain console tools (we use `read_topic.py`).

**Kafka key = HBase row key.** Row keys start with the event time in UTC: `<lastSeen>|<icao24>` for flights, `<pickup time>|<file>|<row number>` for taxis.
- Why: writes are idempotent (a re-sent or re-read message overwrites the same row instead of duplicating it), and time windows become cheap row-key range scans.
- Trade-off: time-ordered keys send all new writes to the same HBase region (hot-spotting). Salting the keys would spread the writes but break the simple range scans. At our volume the simple design is fast enough.

**Topics and partitions.**

| Topic | Partitions | Replication | Reason |
|---|---|---|---|
| `taxis` | 6 | 3 | ~100,000 messages per day; up to 6 parallel consumers; 2 partition leaders per broker |
| `flights` | 3 | 3 | ~500 messages per day; one partition per broker is enough |

- Replication 3 with `min.insync.replicas=2`: one broker can fail without losing data or stopping the producer.
- Size-based retention (`retention.bytes` 768 MiB per taxi partition, 128 MiB segments): at most about 4.5 GiB per broker of the 10 GiB disks.
- The Kafka timestamp is the send time, not the 2023 event time. Otherwise time-based retention would delete the "old" events right away.
- Trade-off: Kafka keeps order only within a partition, so messages with different keys can be read out of order. That's harmless: every consumer writes or filters by event time, not by arrival order.

**Producer settings.** `enable.idempotence=true` (retries never duplicate or reorder within a partition), `compression.type=lz4`, `linger.ms=50`, `batch.size=1 MB`. Batching adds at most 50 ms of latency, which is negligible next to the speed factor, and raises throughput.

**Kafka → HBase with our own consumers.** Two Deployments (`kafka2hbase-flights`, `kafka2hbase-taxis`, 2 replicas each) read their topic in consumer group `kafka2hbase-<topic>`, write batches of up to 500 rows through HBase REST, and commit offsets only after the write succeeded. They replace the earlier Kafka Connect HBase sink.
- Why: the code is short, easy to debug, and encodes values exactly like the initial load.
- Trade-off: our own code to maintain, and REST is slower than the native HBase client. Lag stayed small in practice (below).

**History from HBase, "right now" from Kafka.** Only one endpoint reads Kafka: flights landing in the next N minutes. Spark Structured Streaming reads the topic once with `trigger(availableNow=True)` (everything in the topic, then stop), filters by `now`, and caches the result in Redis for 60 s. All other endpoints scan HBase by row-key range and are cached for 5 min.
- Why: flights still in the air aren't history yet, and reading them from the stream keeps the live view independent of the HBase writer. The cache limits Spark to about one job per minute.
- Trade-off: each cache miss re-reads the whole topic from the earliest offset, so the cost grows with the topic size (bounded by retention). A continuously running query with state would avoid that, but adds a long-running job to operate.

**Running on Kubernetes.** The streamer is a Job: code from a ConfigMap, flight files from a volume, each taxi month downloaded, streamed and deleted. After every simulated day it waits for Kafka to confirm everything and saves the day in a progress file, so a restarted Job continues from there.
- Why: no custom image to build, small disk use, safe to stop and resume.
- Trade-off: the ConfigMap has to be refreshed by hand after a code change, and a crash re-sends up to one simulated day (harmless thanks to the idempotent keys).

### Delivery guarantees

| Step | Guarantee |
|---|---|
| Streamer → Kafka | At-least-once: idempotent producer, flush and progress save per simulated day |
| Kafka → HBase | At-least-once: offsets committed after the HBase write; a crash re-reads from the last commit |
| Result in HBase | Effectively exactly-once: duplicates overwrite the same row key |

### Observed numbers

| Measurement | Value |
|---|---|
| One day (2023-01-01) | 505 flights, 63,027 taxi trips, equal to the rows in the files |
| January 2023 | 16,353 flight rows (16 files), 3,003,739 taxi rows |
| Throughput at ×3600 | 3,600–5,100 messages/s |
| Consumer lag (taxis) | 1,400–9,000 messages in total, about 0.3–2 s of data |

### Limitations

- The dashboard's replay clock is set by hand; it doesn't follow the streamer's clock yet.
- Time-prefixed row keys put all writes on one HBase region.
- The live endpoint re-reads the whole topic on every cache miss.
- One streamer instance: throughput is limited by one producer and by loading each taxi month (1–2 minutes before its first message).
