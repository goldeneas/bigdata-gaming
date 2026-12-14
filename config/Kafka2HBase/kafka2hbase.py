"""Kafka -> HBase connector (one topic -> one HBase table).

Loop: read up to 500 messages from Kafka -> turn each into an HBase row
-> send them to HBase REST in one request -> commit Kafka offsets.
If anything fails, the script exits and Kubernetes restarts it; it then
re-reads from the last commit. Rewriting a row with the same key just
overwrites it, so nothing is lost and nothing is duplicated.
"""
import base64, json, logging, os, signal, struct, sys, urllib.request
from datetime import datetime

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

# Per-topic settings (set in the Deplo)
TOPIC = os.environ["TOPIC"]                  # e.g. taxis_test
TABLE = os.environ["HBASE_TABLE"]            # e.g. taxis_kafka_table
CF = os.environ["COLUMN_FAMILY"]             # e.g. taxis

KAFKA = "kafka-cluster-kafka-bootstrap:9092"
SCHEMA_REGISTRY = "http://schema-registry:8081"
HBASE_REST = "http://hbase-rest:8080"

log = logging.getLogger("kafka2hbase")


def encode(value):
    """Python value -> bytes, the same way the initial load stored them."""
    if isinstance(value, datetime):               # timestamp -> 8 bytes
        return struct.pack(">q", round(value.timestamp() * 1000))
    if isinstance(value, int):                    # int -> 4 bytes
        return struct.pack(">i", value)
    if isinstance(value, float):                  # double -> 8 bytes
        return struct.pack(">d", value)
    return str(value).encode()                    # text -> UTF-8


def read_key(msg, avro):
    raw = msg.key()
    if not raw:
        raise ValueError("message has no key")
    # byte 0 = Avro via Schema Registry, otherwise plain UTF-8 text
    key = avro(raw, SerializationContext(TOPIC, MessageField.KEY)) if raw[0] == 0 else raw.decode()
    if not isinstance(key, str) or not key:
        raise ValueError("key is not a non-empty string: %r" % (key,))
    return key


def to_row(key, record):
    """Kafka message -> (row key, [(column, bytes), ...])."""
    cells = [(name, encode(v)) for name, v in record.items() if v is not None]
    return key, cells


def put_rows(rows):
    """Write rows with one HBase REST request (everything base64, as REST requires)."""
    b64 = lambda b: base64.b64encode(b).decode()
    body = {"Row": [{"key": b64(key.encode()),
                     "Cell": [{"column": b64(("%s:%s" % (CF, name)).encode()), "$": b64(value)}
                              for name, value in cells]}
                    for key, cells in rows]}
    req = urllib.request.Request("%s/%s/batch" % (HBASE_REST, TABLE), method="PUT",
                                 data=json.dumps(body).encode(),
                                 headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req, timeout=60).read()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)   # hide Schema Registry request logs

    avro = AvroDeserializer(SchemaRegistryClient({"url": SCHEMA_REGISTRY}))
    ctx = SerializationContext(TOPIC, MessageField.VALUE)
    consumer = Consumer({"bootstrap.servers": KAFKA,
                         "group.id": "kafka2hbase-" + TOPIC,
                         "auto.offset.reset": "earliest",     # new group starts from the oldest message
                         "enable.auto.commit": False})   # we commit ourselves, after writing
    consumer.subscribe([TOPIC])
    log.info("%s -> HBase table %s (column family %s)", TOPIC, TABLE, CF)

    # On pod stop (SIGTERM) leave the consumer group right away
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
    total = 0
    try:
        while True:
            msgs = consumer.consume(500, timeout=5)           
            for msg in msgs:                                  
                if msg.error():                               # e.g. topic does not exist yet
                    log.warning("Kafka: %s", msg.error()) 
            msgs = [msg for msg in msgs if not msg.error()] 
            rows = []
            for msg in msgs:
                try:
                    rows.append(to_row(read_key(msg, avro), avro(msg.value(), ctx)))
                except Exception as e:                        # broken message: log and skip it
                    log.warning("skipping %s-%d@%d: %s", msg.topic(), msg.partition(), msg.offset(), e)
            if rows:
                put_rows(rows)
                total += len(rows)
                log.info("wrote %d rows (total %d)", len(rows), total)
            if msgs:
                consumer.commit(asynchronous=False)           # only after HBase confirmed the write
    finally:
        consumer.close()
        log.info("stopped")


if __name__ == "__main__":
    main()