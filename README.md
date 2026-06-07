# AI Data Platform

End-to-end **AI Data Engineering** pipeline: ingests unstructured docs (PDF/logs) → processes with PySpark (Medallion: Bronze/Silver/Gold) → generates embeddings → indexes in a vector DB → serves **RAG** queries. Orchestrated with **Airflow**, transformed with **dbt**, containerized with **Docker**.

Built to demonstrate the full scope of an AI-focused Data Engineer role.

## Architecture

```
                    ┌─────────────────────────────────────────────┐
                    │              Airflow (orchestration)         │
                    └─────────────────────────────────────────────┘
                                        │
   BATCH:    PDF / logs ──► ingestion ──┐
             (data/raw)     (extract)   │
                                        ▼
   STREAM:   events ──► Kafka ──► consumer ──► Bronze ──► PySpark ──► Silver ──► Gold ──► dbt marts
             (producer) docs.raw (micro-batch) (parquet)  (clean)    (parquet)  (curated)
                                                              │
                                                              ▼
                                                       embeddings pipeline
                                                       (sentence-transformers)
                                                              │
                                                              ▼
                                                       vector DB (FAISS / pgvector)
                                                              │
                                                              ▼
                                                       RAG query API (retrieval + LLM)
```

Two ingestion paths feed the **same** Bronze layer: a **batch** path (files) and a
**streaming** path (Kafka). Both share schema, so downstream Medallion + RAG is identical.

## Stack

| Layer | Tech |
|-------|------|
| Language | Python, SQL |
| Ingestion (batch) | pypdf, pandas |
| Ingestion (stream) | Apache Kafka (KRaft), kafka-python |
| Processing | PySpark (Medallion architecture) |
| Storage | Parquet data lake (S3-compatible layout) |
| Transformation | dbt (duckdb adapter for local) |
| Embeddings | sentence-transformers (`all-MiniLM-L6-v2`) |
| Vector DB | FAISS (local) / pgvector (prod) |
| RAG | top-k retrieval + cosine similarity + LLM answer |
| Feature store | Feast (offline file + online sqlite) |
| Orchestration | Apache Airflow |
| Infra | Docker, docker-compose |

## Medallion layers

- **Bronze** — raw extracted text, append-only, schema-on-read. Audit trail.
- **Silver** — cleaned, deduplicated, chunked text. One row per chunk + metadata.
- **Gold** — curated chunks ready for embedding + analytics marts (dbt).

## Quickstart

```bash
# 1. install
pip install -r requirements.txt

# 2. drop a PDF in data/raw/  then run pipeline manually
python ingestion/extract.py            # raw -> bronze
python spark_jobs/bronze_to_silver.py  # clean + chunk
python spark_jobs/silver_to_gold.py    # curate
python embeddings/build_index.py       # gold -> vector index
python rag/query.py "your question"    # retrieve + answer

# 3. or run full DAG
docker compose up        # Airflow at localhost:8080, Kafka at localhost:9092
```

### Streaming path (Kafka)

```bash
docker compose up kafka -d           # start broker
python streaming/consumer.py &       # consume docs.raw -> Bronze (micro-batch)
python streaming/producer.py         # replay data/raw/ as a stream
python streaming/producer.py "ad-hoc text event"   # or publish ad-hoc
# then continue: bronze_to_silver -> silver_to_gold -> build_index -> rag/query
```

## Key design decisions (interview talking points)

- **Why vector DB not SQL LIKE?** Semantic search needs cosine similarity over dense embeddings, not lexical match.
- **Chunking strategy:** fixed-size with overlap to preserve context across boundaries.
- **Idempotency:** each layer overwrites by partition; reruns safe (learned from CDC dedup work).
- **Cost optimization:** Parquet columnar + partitioning by ingest date; embeddings cached, not recomputed.
- **Late-arriving data:** Bronze append-only, Silver dedup on content hash.
- **Batch vs streaming:** batch for bulk backfills, Kafka stream for low-latency arrival. Both land in the same Bronze schema — one Medallion pipeline serves both.
- **Delivery semantics:** consumer commits offsets *after* durable write (at-least-once); Silver dedup on `content_hash` makes it effectively-once.
- **Partitioning/keys:** Kafka messages keyed by content hash → stable partition, ordering + dedup friendly.

## Roadmap
- [x] Kafka streaming ingestion path
- [x] Feast feature store integration (see `feature_store/`)
- [ ] pgvector swap for prod
- [ ] Great Expectations data quality gates
