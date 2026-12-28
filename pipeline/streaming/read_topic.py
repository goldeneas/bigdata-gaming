"""
read_topic.py: print the first messages of a topic, key and value decoded with
the Schema Registry (the same way the HBase sink and Spark decode them).

    python read_topic.py flights -n 3
    python read_topic.py taxis -n 3 --bootstrap localhost:9092 --schema-registry http://localhost:8081

It reads from the beginning with a throwaway consumer group and commits
nothing, so it doesn't disturb any real consumer.
"""

import argparse
import os
import uuid

from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("topic")
    parser.add_argument("-n", type=int, default=5, help="how many messages (default 5)")
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    parser.add_argument("--schema-registry",
                        default=os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081"))
    args = parser.parse_args()

    registry = SchemaRegistryClient({"url": args.schema_registry})
    consumer = DeserializingConsumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": f"read-topic-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "key.deserializer": AvroDeserializer(registry),
        "value.deserializer": AvroDeserializer(registry),
    })
    consumer.subscribe([args.topic])
    shown = 0
    try:
        while shown < args.n:
            message = consumer.poll(10)
            if message is None:
                print("(no more messages)")
                break
            if message.error():
                raise SystemExit(message.error())
            shown += 1
            print(f"\n#{shown} partition {message.partition()} offset {message.offset()}")
            print(f"  key   {message.key()}")
            print(f"  value {message.value()}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
