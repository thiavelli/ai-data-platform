"""Ingestion: raw PDF/logs -> Bronze (parquet, append-only).

Extracts text from PDFs and plain logs in data/raw/, writes one row per
source document to the Bronze layer with an audit trail (ingest timestamp,
source path, content hash).
"""
from __future__ import annotations

import hashlib
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from pypdf import PdfReader

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"
BRONZE_DIR = Path(__file__).resolve().parent.parent / "data" / "bronze"


def _content_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _read_pdf(path: Path) -> str:
    reader = PdfReader(str(path))
    return "\n".join(page.extract_text() or "" for page in reader.pages)


def _read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="ignore")


def extract() -> Path:
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    rows: list[dict] = []
    ingest_ts = datetime.now(timezone.utc)

    for path in sorted(RAW_DIR.glob("*")):
        if path.suffix.lower() == ".pdf":
            text = _read_pdf(path)
        elif path.suffix.lower() in {".txt", ".log", ".md"}:
            text = _read_text(path)
        else:
            continue
        if not text.strip():
            continue
        rows.append(
            {
                "source_path": str(path.name),
                "source_type": path.suffix.lower().lstrip("."),
                "raw_text": text,
                "content_hash": _content_hash(text),
                "ingest_ts": ingest_ts,
                "ingest_date": ingest_ts.date().isoformat(),
            }
        )

    if not rows:
        print(f"No ingestable files in {RAW_DIR}. Drop a PDF/.txt/.log there.")
        return BRONZE_DIR

    df = pd.DataFrame(rows)
    # Partition by ingest_date for cost-efficient pruning (Medallion / S3 layout).
    out = BRONZE_DIR / f"ingest_date={rows[0]['ingest_date']}"
    out.mkdir(parents=True, exist_ok=True)
    # coerce ns->us: Spark 3.5 cannot read Parquet TIMESTAMP(NANOS).
    df.to_parquet(out / "docs.parquet", index=False, coerce_timestamps="us", allow_truncated_timestamps=True)
    print(f"Bronze written: {len(df)} docs -> {out}")
    return out


if __name__ == "__main__":
    sys.exit(0 if extract() else 1)
