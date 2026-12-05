import json
import time

import requests
from confluent_kafka import Producer

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {
    "User-Agent": "wiki-edit-platform/0.1 (learning project; your-email@example.com)"
}
BOOTSTRAP_SERVERS = "localhost:19092"
TOPIC = "wiki.edits.raw"

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "client.id": "wiki-edit-producer",
    "acks": "all",
    "enable.idempotence": True,
    "linger.ms": 50,
    "compression.type": "lz4",
})

stats = {"produced": 0, "delivered": 0, "failed": 0}


def on_delivery(err, msg):
    """Runs when Redpanda confirms (or rejects) a message."""
    if err is not None:
        stats["failed"] += 1
        print(f"Delivery failed: {err}")
    else:
        stats["delivered"] += 1


def stream_edits():
    """Connect to Wikipedia and send every edit to Redpanda."""
    with requests.get(STREAM_URL, headers=HEADERS, stream=True, timeout=30) as response:
        response.raise_for_status()
        print("Connected. Streaming edits into Redpanda...")

        for line in response.iter_lines(decode_unicode=True):
            if not line or not line.startswith("data: "):
                continue

            raw = line[len("data: "):]

            try:
                event = json.loads(raw)
            except json.JSONDecodeError:
                continue  # later, these will go to a dead-letter queue

            if event.get("type") != "edit":
                continue

            key = f"{event.get('wiki')}:{event.get('title')}"

            producer.produce(
                TOPIC,
                key=key.encode("utf-8"),
                value=raw.encode("utf-8"),
                on_delivery=on_delivery,
            )
            producer.poll(0)

            stats["produced"] += 1
            if stats["produced"] % 100 == 0:
                print(f"produced={stats['produced']} delivered={stats['delivered']} failed={stats['failed']}")


def main():
    backoff = 1
    while True:
        try:
            stream_edits()
            backoff = 1
        except requests.exceptions.RequestException as e:
            print(f"Stream error: {e}. Reconnecting in {backoff}s...")
            time.sleep(backoff)
            backoff = min(backoff * 2, 60)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopping. Flushing remaining messages...")
    finally:
        remaining = producer.flush(10)
        print(f"Done. {stats} (unsent: {remaining})")