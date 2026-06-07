"""Silver -> Gold: curate chunks for embedding + analytics.

Filters low-value chunks (too short), assigns deterministic ordering, and
writes the curated set the embedding pipeline consumes. Gold is the
contract boundary: stable schema, quality-gated.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession, functions as F, Window

BASE = Path(__file__).resolve().parent.parent / "data"
SILVER = str(BASE / "silver")
GOLD = str(BASE / "gold")

MIN_CHUNK_LEN = 50  # quality gate: drop fragments with no real content


def main() -> None:
    spark = SparkSession.builder.appName("silver_to_gold").getOrCreate()
    silver = spark.read.parquet(SILVER)

    w = Window.partitionBy("source_path").orderBy("chunk_id")
    gold = (
        silver
        .filter(F.col("chunk_len") >= MIN_CHUNK_LEN)
        .withColumn("chunk_seq", F.row_number().over(w))
        .select(
            "chunk_id", "source_path", "chunk_seq",
            "chunk", "chunk_len", "ingest_date",
        )
    )

    gold.write.mode("overwrite").parquet(GOLD)
    print(f"Gold written: {gold.count()} curated chunks -> {GOLD}")
    spark.stop()


if __name__ == "__main__":
    main()
