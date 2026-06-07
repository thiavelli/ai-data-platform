"""Demo: retrieve features the way an AI/ML Engineer would.

Shows both access patterns Feast provides:
  1. Offline / historical (point-in-time join) -> training datasets.
  2. Online (low-latency) -> real-time inference.

Run order:
    python build_features.py        # produce feature parquet
    feast apply                     # register definitions (run in this dir)
    feast materialize-incremental $(date -u +%Y-%m-%dT%H:%M:%S)  # offline->online
    python fetch_features.py
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from feast import FeatureStore

REPO = Path(__file__).resolve().parent
FEATURES = ["doc_stats:n_chunks", "doc_stats:total_chars", "doc_stats:avg_chunk_len"]


def offline_example(store: FeatureStore) -> None:
    """Point-in-time join: features as they were at each event time (no leakage)."""
    entity_df = pd.DataFrame(
        {
            "document_id": ["sample.md"],
            # the moment we want feature values for (e.g. a training label's time)
            "event_timestamp": [datetime.now(timezone.utc)],
        }
    )
    training_df = store.get_historical_features(
        entity_df=entity_df, features=FEATURES
    ).to_df()
    print("== OFFLINE (training / point-in-time) ==")
    print(training_df.to_string(index=False))


def online_example(store: FeatureStore) -> None:
    """Low-latency lookup for inference (reads online store)."""
    rows = store.get_online_features(
        features=FEATURES,
        entity_rows=[{"document_id": "sample.md"}],
    ).to_dict()
    print("\n== ONLINE (serving / low-latency) ==")
    print(rows)


def main() -> None:
    store = FeatureStore(repo_path=str(REPO))
    offline_example(store)
    online_example(store)


if __name__ == "__main__":
    main()
