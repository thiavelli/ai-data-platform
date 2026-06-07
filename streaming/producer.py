"""Kafka producer: stream documents/events into the ingestion topic.

Simulates a real-time source (e.g. app logs, doc uploads, chat messages).
Reads files from data/raw/ OR accepts ad-hoc text, and publishes one JSON
message per document to the `docs.raw` topic. Keyed by content hash so the
same document lands on a stable partition (ordering + dedup friendliness).
"""
from __future__ import annotations

import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

BROKER = "localhost:9092"
TOPIC = "docs.raw"
RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"


def _hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _make_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",        # durability: wait for all in-sync replicas
        retries=3,
        linger_ms=50,      # small batch window for throughput
    )


def publish_text(producer: KafkaProducer, name: str, text: str) -> None:
    h = _hash(text)
    msg = {
        "source_path": name,
        "source_type": "stream",
        "raw_text": text,
        "content_hash": h,
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }
    producer.send(TOPIC, key=h, value=msg)
    print(f"published: {name} (hash={h[:8]})")


def main() -> None:
    producer = _make_producer()

    if len(sys.argv) > 1:  # ad-hoc text from CLI
        publish_text(producer, "cli_input", " ".join(sys.argv[1:]))
    else:                  # replay files as a stream
        for path in sorted(RAW_DIR.glob("*")):
            if path.suffix.lower() in {".txt", ".log", ".md"}:
                publish_text(producer, path.name, path.read_text(encoding="utf-8", errors="ignore"))
                time.sleep(0.5)  # simulate arrival cadence

    producer.flush()
    producer.close()
    print("producer done.")


if __name__ == "__main__":
    main()
