import json
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from confluent_kafka import Consumer

BOOTSTRAP_SERVERS = "localhost:19092"
TOPIC = "wiki.edits.raw"
GROUP_ID = "bronze-minio"

S3_ENDPOINT = "http://localhost:8333"
S3_ACCESS_KEY = "minioadmin"
S3_SECRET_KEY = "minioadmin123"
BUCKET = "lakehouse"
PREFIX = "bronze/wiki_edits"

MAX_BATCH_SIZE = 500
MAX_BATCH_SECONDS = 60

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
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


def date_hour_path(event):
    """Turn the edit's event time into 'date=YYYY-MM-DD/hour=HH'."""
    dt_text = event.get("meta", {}).get("dt")
    try:
        ts = datetime.fromisoformat(dt_text.replace("Z", "+00:00"))
    except (AttributeError, ValueError):
        ts = datetime.now(timezone.utc)
    return f"date={ts:%Y-%m-%d}/hour={ts:%H}"


def flush(batch):
    """Write the batch to storage, then save the bookmark."""
    groups = defaultdict(list)
    for raw, event in batch:
        groups[date_hour_path(event)].append(raw)

    for path, lines in groups.items():
        key = f"{PREFIX}/{path}/batch_{int(time.time())}_{uuid.uuid4().hex[:8]}.jsonl"
        body = "\n".join(lines).encode("utf-8")
        s3.put_object(Bucket=BUCKET, Key=key, Body=body)
        print(f"wrote {len(lines):>4} edits -> s3://{BUCKET}/{key}")

    consumer.commit(asynchronous=False)


def main():
    consumer.subscribe([TOPIC])
    print(f"Writing '{TOPIC}' to s3://{BUCKET}/{PREFIX} as group '{GROUP_ID}'... (Ctrl+C to stop)")

    batch = []
    batch_started = None

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is not None and not msg.error():
                raw = msg.value().decode("utf-8", errors="replace")
                try:
                    event = json.loads(raw)
                except json.JSONDecodeError:
                    print(f"SKIPPED bad message at p{msg.partition()} offset={msg.offset()}")
                    event = None

                if event is not None:
                    if not batch:
                        batch_started = time.time()
                    batch.append((raw, event))
            elif msg is not None:
                print(f"Consumer error: {msg.error()}")

            is_full = len(batch) >= MAX_BATCH_SIZE
            is_old = batch and time.time() - batch_started >= MAX_BATCH_SECONDS
            if is_full or is_old:
                flush(batch)
                batch = []

    except KeyboardInterrupt:
        print("\nStopping... writing the last batch.")
        if batch:
            flush(batch)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
    