# AI Data Platform

End-to-end **AI Data Engineering** pipeline: ingests unstructured docs (PDF/logs) → processes with PySpark (Medallion: Bronze/Silver/Gold) → generates embeddings → indexes in a vector DB → serves **RAG** queries. Orchestrated with **Airflow**, transformed with **dbt**, containerized with **Docker**.

Built to demonstrate the full scope of an AI-focused Data Engineer role.

## Architecture

```
                    ┌─────────────────────────────────────────────┐
                    │              Airflow (orchestration)         │
                    └─────────────────────────────────────────────┘
                                        │
   PDF / logs ──► ingestion ──► Bronze ──► PySpark ──► Silver ──► Gold ──► dbt marts
   (data/raw)     (extract)    (parquet)  (clean)    (parquet)  (curated)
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

## Stack

| Layer | Tech |
|-------|------|
| Language | Python, SQL |
| Ingestion | pypdf, pandas |
| Processing | PySpark (Medallion architecture) |
| Storage | Parquet data lake (S3-compatible layout) |
| Transformation | dbt (duckdb adapter for local) |
| Embeddings | sentence-transformers (`all-MiniLM-L6-v2`) |
| Vector DB | FAISS (local) / pgvector (prod) |
| RAG | top-k retrieval + cosine similarity + LLM answer |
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
docker compose up        # Airflow at localhost:8080
```

## Key design decisions (interview talking points)

- **Why vector DB not SQL LIKE?** Semantic search needs cosine similarity over dense embeddings, not lexical match.
- **Chunking strategy:** fixed-size with overlap to preserve context across boundaries.
- **Idempotency:** each layer overwrites by partition; reruns safe (learned from CDC dedup work).
- **Cost optimization:** Parquet columnar + partitioning by ingest date; embeddings cached, not recomputed.
- **Late-arriving data:** Bronze append-only, Silver dedup on content hash.

## Roadmap
- [ ] Kafka streaming ingestion path
- [ ] Feast feature store integration
- [ ] pgvector swap for prod
- [ ] Great Expectations data quality gates
