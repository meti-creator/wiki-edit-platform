import json

from confluent_kafka import Consumer

BOOTSTRAP_SERVERS = "localhost:19092"

TOPIC = "wiki.edits.raw"
GROUP_ID = "bronze-writer"
COMMIT_EVERY = 50

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})


def main():
    consumer.subscribe([TOPIC])
    print(f"Reading from '{TOPIC}' as group '{GROUP_ID}'... (Ctrl+C to stop)")

    count = 0
    while True:
        msg = consumer.poll(1.0)

        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        try:
            event = json.loads(msg.value())
        except json.JSONDecodeError:
            print(f"SKIPPED bad message at p{msg.partition()} offset={msg.offset()}: {msg.value()[:50]!r}")
            continue
        print(f"p{msg.partition()} offset={msg.offset()} | {event.get('wiki')}: {event.get('title')}")

        count += 1
        if count % COMMIT_EVERY == 0:
            consumer.commit(asynchronous=False)
            print(f"--- bookmark saved after {count} messages ---")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopping...")
    finally:
        consumer.close()
    

