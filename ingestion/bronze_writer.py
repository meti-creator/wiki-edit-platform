import json
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import Consumer, Producer

import config

BOOTSTRAP_SERVERS = config.KAFKA_BOOTSTRAP_SERVERS
TOPIC = config.RAW_TOPIC
DLQ_TOPIC = config.DLQ_TOPIC
GROUP_ID = "bronze-minio"

S3_ENDPOINT = config.S3_ENDPOINT
S3_ACCESS_KEY = config.S3_ACCESS_KEY
S3_SECRET_KEY = config.S3_SECRET_KEY
BUCKET = config.S3_BUCKET
PREFIX = "bronze/wiki_edits"

MAX_BATCH_SIZE = 500
MAX_BATCH_SECONDS = 60

REQUIRED_FIELDS = {
    "wiki": str,
    "title": str,
    "user": str,
    "bot": bool,
    "timestamp": int,
}

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})

dlq_producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": "bronze-writer-dlq",
    "acks": "all",
    "enable.idempotence": True,
})

s3 = boto3.client(
    "s3",
    endpoint_url=S3_ENDPOINT,
    aws_access_key_id=S3_ACCESS_KEY,
    aws_secret_access_key=S3_SECRET_KEY,
)

try:
    s3.head_bucket(Bucket=BUCKET)
except ClientError:
    s3.create_bucket(Bucket=BUCKET)
    print(f"Created bucket '{BUCKET}'")

stats = {"saved": 0, "dead_lettered": 0}
uncommitted = {"count": 0, "since": None}


def validate(event):
    """Return None if the edit is valid, or a short reason if it isn't."""
    if not isinstance(event, dict):
        return "not a JSON object"

    for field, expected_type in REQUIRED_FIELDS.items():
        if field not in event:
            return f"missing field '{field}'"
        value = event[field]
        if expected_type is int and isinstance(value, bool):
            return f"field '{field}' should be int, got bool"
        if not isinstance(value, expected_type):
            return f"field '{field}' should be {expected_type.__name__}, got {type(value).__name__}"

    meta = event.get("meta")
    if not isinstance(meta, dict) or not isinstance(meta.get("dt"), str):
        return "missing field 'meta.dt'"
    try:
        datetime.fromisoformat(meta["dt"].replace("Z", "+00:00"))
    except ValueError:
        return f"meta.dt is not a valid date: {meta['dt']!r}"

    return None


def send_to_dlq(msg, reason):
    """Send the original message, unchanged, to the DLQ with the reason in headers."""
    dlq_producer.produce(
        DLQ_TOPIC,
        key=msg.key(),
        value=msg.value(),
        headers={
            "error.reason": reason,
            "source.topic": msg.topic(),
            "source.partition": str(msg.partition()),
            "source.offset": str(msg.offset()),
            "failed.at": datetime.now(timezone.utc).isoformat(),
        },
    )
    dlq_producer.poll(0)
    stats["dead_lettered"] += 1
    print(f"DLQ  p{msg.partition()} offset={msg.offset()}: {reason}")


def parse_and_validate(msg):
    """Return (raw, event) for a good edit, or None after sending a bad one to the DLQ."""
    raw = msg.value().decode("utf-8", errors="replace")
    try:
        event = json.loads(raw)
    except json.JSONDecodeError:
        send_to_dlq(msg, "invalid JSON")
        return None

    reason = validate(event)
    if reason is not None:
        send_to_dlq(msg, reason)
        return None

    return raw, event


def date_hour_path(event):
    """Turn the edit's event time into 'date=YYYY-MM-DD/hour=HH'."""
    ts = datetime.fromisoformat(event["meta"]["dt"].replace("Z", "+00:00"))
    return f"date={ts:%Y-%m-%d}/hour={ts:%H}"


def flush(batch):
    """Upload good edits, make sure DLQ messages arrived, then save the bookmark."""
    if uncommitted["count"] == 0:
        return

    groups = defaultdict(list)
    for raw, event in batch:
        groups[date_hour_path(event)].append(raw)

    for path, lines in groups.items():
        key = f"{PREFIX}/{path}/batch_{int(time.time())}_{uuid.uuid4().hex[:8]}.jsonl"
        body = "\n".join(lines).encode("utf-8")
        s3.put_object(Bucket=BUCKET, Key=key, Body=body)
        print(f"wrote {len(lines):>4} edits -> s3://{BUCKET}/{key}")

    remaining = dlq_producer.flush(10)
    if remaining > 0:
        raise RuntimeError(f"{remaining} DLQ messages not delivered; not saving bookmark")

    consumer.commit(asynchronous=False)
    uncommitted["count"] = 0
    uncommitted["since"] = None
    stats["saved"] += len(batch)
    print(f"--- bookmark saved | saved={stats['saved']} dead_lettered={stats['dead_lettered']} ---")


def main():
    consumer.subscribe([TOPIC])
    print(f"Writing '{TOPIC}' to s3://{BUCKET}/{PREFIX} as group '{GROUP_ID}'... (Ctrl+C to stop)")

    batch = []

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is not None and msg.error():
                print(f"Consumer error: {msg.error()}")
            elif msg is not None:
                if uncommitted["count"] == 0:
                    uncommitted["since"] = time.time()
                uncommitted["count"] += 1

                parsed = parse_and_validate(msg)
                if parsed is not None:
                    batch.append(parsed)

            is_full = len(batch) >= MAX_BATCH_SIZE
            is_old = (
                uncommitted["count"] > 0
                and time.time() - uncommitted["since"] >= MAX_BATCH_SECONDS
            )
            if is_full or is_old:
                flush(batch)
                batch = []

    except KeyboardInterrupt:
        print("\nStopping... writing the last batch.")
        flush(batch)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()