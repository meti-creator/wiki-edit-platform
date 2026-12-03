import json
import requests

STREAM_URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {
    "User-Agent": "wiki-edit-platform/0.1 (learning project; your-email@example.com)"
}


def main():
    print("Connecting to Wikipedia's live stream... (Ctrl+C to stop)")
    with requests.get(STREAM_URL, headers=HEADERS, stream=True, timeout=30) as response:
        response.raise_for_status()

        for line in response.iter_lines(decode_unicode=True):
            if not line or not line.startswith("data: "):
                continue

            event = json.loads(line[len("data: "):])

            if event.get("type") != "edit":
                continue
            if event.get("wiki") != "enwiki":
                continue

            who = "BOT  " if event.get("bot") else "HUMAN"
            print(f"[{who}] {event.get('wiki')}: {event.get('title')}  (by {event.get('user')})")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")