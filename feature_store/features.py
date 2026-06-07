"""Feast feature definitions: entity, source, feature view.

`feast apply` reads this to register the feature store. The AI/ML Engineer then
pulls features by entity for training (historical / point-in-time) and serving
(online, low latency).
"""
from datetime import timedelta
from pathlib import Path

from feast import Entity, FeatureView, Field, FileSource
from feast.types import Float32, Int64

DATA = Path(__file__).resolve().parent / "data" / "doc_features.parquet"

# Entity: the thing we attach features to (join key for ML).
document = Entity(
    name="document",
    join_keys=["document_id"],
    description="A source document ingested into the platform.",
)

# Offline source: the parquet produced by build_features.py.
doc_source = FileSource(
    name="doc_features_source",
    path=str(DATA),
    timestamp_field="event_timestamp",
)

# Feature view: named group of features tied to the entity + source.
doc_stats_fv = FeatureView(
    name="doc_stats",
    entities=[document],
    ttl=timedelta(days=30),  # how long a feature stays fresh in online store
    schema=[
        Field(name="n_chunks", dtype=Int64),
        Field(name="total_chars", dtype=Int64),
        Field(name="avg_chunk_len", dtype=Float32),
    ],
    source=doc_source,
    online=True,
)
