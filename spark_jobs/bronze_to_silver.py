"""Bronze -> Silver: clean, dedup, chunk.

PySpark job. Reads raw docs from Bronze, normalizes whitespace, deduplicates
on content_hash (handles late-arriving / re-ingested docs), then explodes each
document into overlapping text chunks (one row per chunk) ready for embedding.
"""
from __future__ import annotations

import re
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, StringType

BASE = Path(__file__).resolve().parent.parent / "data"
BRONZE = str(BASE / "bronze")
SILVER = str(BASE / "silver")

CHUNK_SIZE = 800        # chars per chunk
CHUNK_OVERLAP = 120     # overlap preserves context across boundaries


def _chunk(text: str) -> list[str]:
    text = re.sub(r"\s+", " ", text or "").strip()
    if not text:
        return []
    step = CHUNK_SIZE - CHUNK_OVERLAP
    return [text[i : i + CHUNK_SIZE] for i in range(0, len(text), step) if text[i : i + CHUNK_SIZE].strip()]


def main() -> None:
    spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()
    chunk_udf = F.udf(_chunk, ArrayType(StringType()))

    bronze = spark.read.parquet(BRONZE)

    # Dedup: keep one row per content_hash (idempotent reruns, late data safe).
    deduped = bronze.dropDuplicates(["content_hash"])

    chunked = (
        deduped
        .withColumn("chunk", F.explode(chunk_udf(F.col("raw_text"))))
        .withColumn("chunk_id", F.expr("uuid()"))
        .withColumn("chunk_len", F.length("chunk"))
        .select(
            "chunk_id", "source_path", "source_type",
            "content_hash", "chunk", "chunk_len",
            "ingest_date", "ingest_ts",
        )
    )

    chunked.write.mode("overwrite").partitionBy("ingest_date").parquet(SILVER)
    print(f"Silver written: {chunked.count()} chunks -> {SILVER}")
    spark.stop()


if __name__ == "__main__":
    main()
