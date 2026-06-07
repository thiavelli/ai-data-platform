# Sample Corpus: AI Data Engineering Concepts

## Medallion Architecture
The Medallion architecture organizes a data lake into three layers. The Bronze
layer holds raw ingested data, append-only, preserving an audit trail. The
Silver layer contains cleaned, deduplicated, and conformed data. The Gold layer
holds curated, business-ready datasets optimized for consumption.

## Retrieval-Augmented Generation (RAG)
RAG combines a retrieval system with a generative model. Documents are split
into chunks, embedded into dense vectors, and stored in a vector database. At
query time, the question is embedded and the most similar chunks are retrieved
via cosine similarity, then passed as context to a language model that composes
a grounded answer. RAG reduces hallucination by grounding responses in source
documents.

## Embeddings
An embedding is a dense numeric vector representing the semantic meaning of
text. Similar meanings map to nearby vectors. Models like all-MiniLM-L6-v2
produce 384-dimensional embeddings. Normalizing vectors lets inner product
equal cosine similarity, which is efficient for nearest-neighbor search.

## Vector Databases
Vector databases index high-dimensional embeddings for fast similarity search.
FAISS is an in-memory library for local use. pgvector adds vector search to
Postgres for production. Pinecone and Weaviate are managed vector services.
Unlike SQL LIKE (lexical match), vector search finds semantically related text.

## Cost Optimization
Storing data in columnar Parquet format with partitioning enables predicate
pushdown and partition pruning, reducing scan costs. Caching embeddings avoids
recomputation. Lifecycle policies move cold data to cheaper storage tiers.
