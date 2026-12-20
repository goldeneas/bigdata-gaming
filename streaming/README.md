# stream_to_kafka.py

The "Python script: converting to Avro, simulate live streaming" box of our architecture. It replays the saved flight and taxi files as if they were happening live, and sends every row to Kafka as an Avro message:

| Data | Files | Topic | Key (= HBase row key) |
|---|---|---|---|
| Flights | `download_flight_data/data/opensky_trino_arrivals/*.csv` | `flights` | `<lastSeen UTC>\|<icao24>` |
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
pip install -r streaming/requirements.txt
```

Keep `common/` and `converter/` next to `streaming/`. Taxi files go in `converter/data/taxi/` (or set `TAXI_DATA_DIR`), e.g.:

```powershell
mkdir converter/data/taxi -Force
Invoke-WebRequest https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet -OutFile converter/data/taxi/yellow_tripdata_2023-01.parquet
```

A month without a taxi file is streamed with flights only (warning in the log). With `TAXI_DOWNLOAD=1` the script downloads each month itself and deletes it after streaming it.

## Run it locally (Docker)

From this folder (`streaming/`):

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
kubectl create configmap stream-code --from-file=streaming/stream_to_kafka.py --from-file=converter/convert_to_avro.py --from-file=common/shared.py --dry-run=client -o yaml | kubectl apply -f -
kubectl get configmap stream-code -o jsonpath='{.data.stream_to_kafka\.py}' | grep first_seen_ts   # check: the takeoff version is in
```
The ConfigMap is built from your local files, so run it from a checkout that has the change (takeoff streaming: commit `03131b7`). A running pod keeps the code it started with: delete the Job and apply it again after refreshing.
(First time only: `kubectl apply -f streaming/k8s/stream-volume.yaml`, `kubectl cp download_flight_data/data/opensky_trino_arrivals stream-upload:/work/flights`, `kubectl delete pod stream-upload`.)

The real run:

1. Check the consumers read the real topics with the current script: `kubectl get deploy kafka2hbase-flights -o jsonpath="{.spec.template.spec.containers[0].env}"` shows `TOPIC flights`, `HBASE_TABLE flights`.
2. Create the topics `taxis` (6 partitions) and `flights` (3), replication 3, with `retention.bytes` (brokers have 10 Gi each); commands in the handbook.
3. Stage 1, one test day into the real tables: `k8s/stream-job.yaml` is set to it (`2023-01-01`, speed `3600`, `TOPIC_SUFFIX ""`). `kubectl delete job stream-to-kafka --ignore-not-found`, `kubectl apply -f streaming/k8s/stream-job.yaml`, `kubectl logs -f job/stream-to-kafka`. Then check the day in HBase (`python tools/hbase_peek.py flights --start 2023-01-01 --stop 2023-01-02`, with `kubectl port-forward svc/hbase-thrift 9090:9090`).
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
| `FLIGHTS_DATA_DIR` / `TAXI_DATA_DIR` | | `download_flight_data/data/opensky_trino_arrivals` / `converter/data/taxi` |
| `TAXI_DOWNLOAD` | | `0` (`1` = download from TLC, delete after streaming) |
| `PROGRESS_FILE` | | `streaming/stream_progress.json` |
| `LOG_EVERY_SECONDS` | | `30` |
| `TAXI_SOURCE_TZ`, `READ_BATCH_SIZE` | | from `shared.py` (`America/New_York`, `50000`) |

## Tests

```powershell
cd streaming
python -m unittest -v test_stream_to_kafka
```

15 tests with small made-up files and a fake Kafka: time order, keys equal to `shared.py`'s (row numbers survive the sort), odd taxi times sent at the month's edge, shorter periods, resuming, Avro round trip, pacing, deleting downloaded months.

Checked against the local Docker Kafka (2026-12-01): 2023-01-01 gave 505 flights and 63,027 taxis in Kafka, exactly the rows in the files; all four schemas registered; keys and values decode with the Schema Registry; the paced run kept ×3600.
