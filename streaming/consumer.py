"""Kafka consumer: stream `docs.raw` -> Bronze (micro-batch parquet).

Consumes messages from the ingestion topic and lands them in the Bronze layer
in micro-batches. Manual offset commit AFTER a batch is durably written gives
at-least-once delivery; dedup on content_hash downstream (Silver) makes the
end-to-end pipeline effectively-once. Mirrors the batch ingestion schema so
both paths feed the same Medallion lake.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from kafka import KafkaConsumer

BROKER = "localhost:9092"
TOPIC = "docs.raw"
GROUP = "bronze-loader"
BRONZE_DIR = Path(__file__).resolve().parent.parent / "data" / "bronze"
BATCH_SIZE = 50
BATCH_TIMEOUT_MS = 5000


def _make_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BROKER,
        group_id=GROUP,
        enable_auto_commit=False,            # commit only after write
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        consumer_timeout_ms=BATCH_TIMEOUT_MS,
    )


def _flush(rows: list[dict]) -> None:
    if not rows:
        return
    now = datetime.now(timezone.utc)
    for r in rows:
        r["ingest_ts"] = now
        r["ingest_date"] = now.date().isoformat()
    df = pd.DataFrame(rows)
    out = BRONZE_DIR / f"ingest_date={df.iloc[0]['ingest_date']}"
    out.mkdir(parents=True, exist_ok=True)
    # Unique filename per micro-batch (append semantics on the lake).
    fname = f"stream_{now.strftime('%H%M%S_%f')}.parquet"
    # coerce ns->us: Spark 3.5 cannot read Parquet TIMESTAMP(NANOS).
    df.to_parquet(out / fname, index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    print(f"flushed {len(df)} msgs -> {out / fname}")


def main() -> None:
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    consumer = _make_consumer()
    buffer: list[dict] = []
    print(f"consuming {TOPIC} (group={GROUP}). Ctrl-C to stop.")
    try:
        for message in consumer:
            buffer.append(message.value)
            if len(buffer) >= BATCH_SIZE:
                _flush(buffer)
                consumer.commit()   # at-least-once: commit after durable write
                buffer = []
    except KeyboardInterrupt:
        pass
    finally:
        _flush(buffer)              # drain on shutdown / idle timeout
        consumer.commit()
        consumer.close()
        print("consumer stopped.")


if __name__ == "__main__":
    main()
