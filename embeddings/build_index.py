"""Embeddings pipeline: Gold chunks -> vector index (FAISS).

Reads curated Gold chunks, generates dense embeddings with
sentence-transformers (batched), and builds a FAISS index using inner product
on L2-normalized vectors (== cosine similarity). Persists index + metadata
sidecar so RAG retrieval can map vector hits back to source text.
"""
from __future__ import annotations

import json
from pathlib import Path

import faiss
import numpy as np
import pandas as pd
from sentence_transformers import SentenceTransformer

BASE = Path(__file__).resolve().parent.parent / "data"
GOLD = BASE / "gold"
INDEX_DIR = Path(__file__).resolve().parent.parent / "vectorstore" / "index"
MODEL_NAME = "all-MiniLM-L6-v2"  # 384-dim, fast, strong baseline
BATCH = 64


def _load_gold() -> pd.DataFrame:
    files = list(GOLD.rglob("*.parquet"))
    if not files:
        raise FileNotFoundError(f"No Gold parquet in {GOLD}. Run the Spark jobs first.")
    return pd.concat((pd.read_parquet(f) for f in files), ignore_index=True)


def build() -> None:
    df = _load_gold()
    model = SentenceTransformer(MODEL_NAME)

    embeddings = model.encode(
        df["chunk"].tolist(),
        batch_size=BATCH,
        show_progress_bar=True,
        normalize_embeddings=True,  # cosine via inner product
    ).astype("float32")

    dim = embeddings.shape[1]
    index = faiss.IndexFlatIP(dim)
    index.add(embeddings)

    INDEX_DIR.mkdir(parents=True, exist_ok=True)
    faiss.write_index(index, str(INDEX_DIR / "chunks.faiss"))

    # Metadata sidecar: row i in index -> source chunk.
    meta = df[["chunk_id", "source_path", "chunk_seq", "chunk"]].to_dict("records")
    (INDEX_DIR / "meta.json").write_text(json.dumps(meta, ensure_ascii=False))
    (INDEX_DIR / "config.json").write_text(json.dumps({"model": MODEL_NAME, "dim": dim}))

    print(f"Index built: {index.ntotal} vectors (dim={dim}) -> {INDEX_DIR}")


if __name__ == "__main__":
    build()
