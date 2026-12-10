import os

from dotenv import load_dotenv

load_dotenv()


def required(name):
    """Read a setting that must exist, with a clear error if it doesn't."""
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing setting '{name}'. Add it to your .env file (see .env.example).")
    return value


KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
RAW_TOPIC = os.environ.get("RAW_TOPIC", "wiki.edits.raw")
DLQ_TOPIC = os.environ.get("DLQ_TOPIC", "wiki.edits.dlq")

S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://localhost:8333")
S3_ACCESS_KEY = required("S3_ACCESS_KEY")
S3_SECRET_KEY = required("S3_SECRET_KEY")
S3_BUCKET = os.environ.get("S3_BUCKET", "lakehouse")

CONTACT_EMAIL = required("CONTACT_EMAIL")
USER_AGENT = f"wiki-edit-platform/0.1 (learning project; {CONTACT_EMAIL})"