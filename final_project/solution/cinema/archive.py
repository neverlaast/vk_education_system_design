import base64
import itertools
import json
import os
import signal
from hashlib import sha256

from confluent_kafka import Consumer, TopicPartition

from cinema.storage import TOPICS, DATASET, archive_prefix, ensure_bucket, now, put_once, s3


def store_batch(client, messages):
    ordered = sorted(messages, key=lambda m: (m.topic(), m.partition(), m.offset()))
    offsets = []
    for (topic, partition), records in itertools.groupby(ordered, lambda m: (m.topic(), m.partition())):
        rows = []
        for message in records:
            value = message.value()
            try:
                payload, encoded = value.decode("utf-8"), None
            except (AttributeError, UnicodeError):
                payload, encoded = None, None if value is None else base64.b64encode(value).decode()
            rows.append({
                "offset": message.offset(), "partition": partition, "topic": topic,
                "broker_timestamp_ms": message.timestamp()[1], "archived_at": now().isoformat(),
                "payload": payload, "payload_base64": encoded,
                "key_base64": base64.b64encode(message.key()).decode() if message.key() else None,
            })
        first, last = rows[0]["offset"], rows[-1]["offset"]
        identity = sha256(",".join(str(row["offset"]) for row in rows).encode()).hexdigest()[:16]
        key = f"{archive_prefix(topic)}{partition}/{first:020d}-{last:020d}-{identity}.jsonl"
        put_once(client, key, "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows).encode())
        offsets.append(TopicPartition(topic, partition, last + 1))
        print(f"Archived {len(rows)} records: {topic}/{partition} offsets {first}..{last}", flush=True)
    return offsets


def main():
    client = s3()
    ensure_bucket(client)
    consumer = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"),
        "group.id": f"cinema_s3_archive_{DATASET}_v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer.subscribe(list(TOPICS))
    try:
        while running:
            batch = consumer.consume(num_messages=500, timeout=2)
            good = []
            for message in batch:
                if message.error():
                    raise RuntimeError(str(message.error()))
                good.append(message)
            if good:
                committed = consumer.commit(offsets=store_batch(client, good), asynchronous=False)
                if any(partition.error for partition in committed):
                    raise RuntimeError(f"Offset commit failed: {committed}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
