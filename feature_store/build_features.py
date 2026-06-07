"""Build the offline feature source (Gold chunks -> feature parquet).

Derives ML features per document from the Gold layer and writes a parquet the
Feast FileSource reads. Demonstrates the Data Engineer half of the feature-store
contract: produce clean, point-in-time-correct feature rows; the AI Engineer
consumes them via Feast for training/serving.

Features per document entity:
  - n_chunks        : how many chunks the doc produced
  - total_chars     : total text volume
  - avg_chunk_len   : mean chunk size
  - event_timestamp : when features were computed (point-in-time key)
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

BASE = Path(__file__).resolve().parent.parent / "data"
GOLD = BASE / "gold"
OUT = Path(__file__).resolve().parent / "data" / "doc_features.parquet"


def _load_gold() -> pd.DataFrame:
    files = list(GOLD.rglob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No Gold parquet in {GOLD}. Run the pipeline first.")
    return pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)


def build() -> None:
    gold = _load_gold()
    feats = (
        gold.groupby("source_path")
        .agg(
            n_chunks=("chunk_id", "count"),
            total_chars=("chunk_len", "sum"),
            avg_chunk_len=("chunk_len", "mean"),
        )
        .reset_index()
        .rename(columns={"source_path": "document_id"})
    )
    feats["avg_chunk_len"] = feats["avg_chunk_len"].round(1)
    # event_timestamp: required by Feast for point-in-time joins.
    feats["event_timestamp"] = datetime.now(timezone.utc)

    OUT.parent.mkdir(parents=True, exist_ok=True)
    feats.to_parquet(OUT, index=False)
    print(f"Feature source written: {len(feats)} rows -> {OUT}")
    print(feats.to_string(index=False))


if __name__ == "__main__":
    build()
