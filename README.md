# AI Data Platform

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-3.7-231F20?logo=apachekafka&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.9-017CEE?logo=apacheairflow&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.8-FF694B?logo=dbt&logoColor=white)
![Feast](https://img.shields.io/badge/Feast-0.40-1EAEDB)
![Docker](https://img.shields.io/badge/Docker-compose-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

End-to-end **AI Data Engineering** platform: ingests unstructured docs (PDF/logs) via **batch + Kafka streaming** → processes with PySpark (Medallion: Bronze/Silver/Gold) → generates embeddings → indexes in a vector DB → serves **RAG** queries. Features served via **Feast**. Orchestrated with **Airflow**, transformed with **dbt**, containerized with **Docker**.

Built to demonstrate the full scope of an AI-focused Data Engineer role.

![Pipeline demo](docs/demo.png)

## Architecture

```mermaid
flowchart TB
    subgraph ING["Ingestion"]
        FILES["PDF / logs<br/>(data/raw)"] --> EXTRACT["batch extract"]
        EVENTS["events"] --> KAFKA["Kafka<br/>docs.raw"] --> CONSUMER["stream consumer<br/>(micro-batch)"]
    end

    EXTRACT --> BRONZE
    CONSUMER --> BRONZE

    subgraph LAKE["Medallion Data Lake (Parquet)"]
        BRONZE["Bronze<br/>raw, append-only"] --> SILVER["Silver<br/>clean, dedup, chunk"] --> GOLD["Gold<br/>curated, quality-gated"]
    end

    GOLD --> DBT["dbt marts<br/>(analytics + DQ tests)"]
    GOLD --> EMB["embeddings pipeline<br/>(sentence-transformers)"]
    GOLD --> FEAST["Feast feature store<br/>(offline + online)"]

    EMB --> VDB["vector DB<br/>(FAISS / pgvector)"] --> RAG["RAG query<br/>(retrieval + LLM)"]
    FEAST --> ML["AI / ML Engineers<br/>(training + serving)"]

    AIRFLOW(["Airflow orchestration"]) -.orchestrates.-> ING & LAKE & DBT & EMB & FEAST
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

## Verified end-to-end ✅

Full pipeline run locally (Python 3.9 venv, Java 17 for Spark):

```
Bronze written: 1 docs       -> data/bronze/ingest_date=2026-06-07
Silver written: 3 chunks     -> data/silver
Gold   written: 3 chunks     -> data/gold
Index  built:   3 vectors (dim=384)

RAG query: "what is the medallion architecture?"
  Top chunks: sample.md#2 (0.25), sample.md#1 (0.05), sample.md#3 (0.03)   # correct chunk ranked #1

Feast OFFLINE (point-in-time): document_id=sample.md  n_chunks=3  avg_chunk_len=649.7
Feast ONLINE  (serving):       {'n_chunks': [3], 'avg_chunk_len': [649.7], ...}

dbt:  PASS=2 models   |   dbt test: PASS=6  (not_null + unique gates)
```

> **Requirements:** Python 3.11 (Docker path) or 3.9+ locally; **Java 17** for PySpark
> (Spark 3.5 does not support Java 21+). `brew install openjdk@17`.

## Project structure

```
ai-data-platform/
├── ingestion/          # batch: raw PDF/logs -> Bronze
├── streaming/          # Kafka producer + consumer -> Bronze
├── spark_jobs/         # PySpark: Bronze->Silver->Gold (Medallion)
├── embeddings/         # Gold -> FAISS vector index
├── vectorstore/        # persisted index + metadata
├── rag/                # retrieval + LLM answer
├── feature_store/      # Feast: feature definitions + serving
├── dbt/                # ELT marts + data quality tests
├── airflow/dags/       # orchestration DAG
├── data/               # raw / bronze / silver / gold (lake layers)
├── Dockerfile
├── docker-compose.yml  # Airflow + Kafka + pgvector
├── Makefile            # one-command pipeline runs
└── INTERVIEW_PREP.md   # Q&A bank for the technical interview
```

## Medallion layers

- **Bronze** — raw extracted text, append-only, schema-on-read. Audit trail.
- **Silver** — cleaned, deduplicated, chunked text. One row per chunk + metadata.
- **Gold** — curated chunks ready for embedding + analytics marts (dbt).

## Quickstart

```bash
make install                       # install deps
make pipeline                      # raw -> gold -> index + features
make rag Q="what is RAG?"          # query the RAG system
make help                          # list all commands
```

Manual / step-by-step:

```bash
python ingestion/extract.py            # raw -> bronze
python spark_jobs/bronze_to_silver.py  # clean + chunk
python spark_jobs/silver_to_gold.py    # curate
python embeddings/build_index.py       # gold -> vector index
python rag/query.py "your question"    # retrieve + answer

# or run the full DAG:
docker compose up                  # Airflow :8080, Kafka :9092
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
