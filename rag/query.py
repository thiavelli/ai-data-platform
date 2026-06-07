"""RAG query: retrieve top-k chunks + compose an answer.

Embeds the user question with the same model used at index time, runs cosine
top-k retrieval over the FAISS index, and assembles a grounded prompt. The
LLM call is pluggable: set OPENAI_API_KEY to get a real answer, otherwise the
retrieved context is printed (so the retrieval layer is demoable offline).
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import faiss
from sentence_transformers import SentenceTransformer

INDEX_DIR = Path(__file__).resolve().parent.parent / "vectorstore" / "index"
TOP_K = 4


def _load():
    cfg = json.loads((INDEX_DIR / "config.json").read_text())
    index = faiss.read_index(str(INDEX_DIR / "chunks.faiss"))
    meta = json.loads((INDEX_DIR / "meta.json").read_text())
    model = SentenceTransformer(cfg["model"])
    return index, meta, model


def retrieve(question: str, k: int = TOP_K) -> list[dict]:
    index, meta, model = _load()
    q = model.encode([question], normalize_embeddings=True).astype("float32")
    scores, ids = index.search(q, k)
    hits = []
    for score, idx in zip(scores[0], ids[0]):
        if idx == -1:
            continue
        hit = dict(meta[idx])
        hit["score"] = float(score)
        hits.append(hit)
    return hits


def _build_prompt(question: str, hits: list[dict]) -> str:
    context = "\n\n".join(f"[{h['source_path']}#{h['chunk_seq']}] {h['chunk']}" for h in hits)
    return (
        "Answer the question using ONLY the context below. "
        "If the answer is not in the context, say you don't know.\n\n"
        f"Context:\n{context}\n\nQuestion: {question}\nAnswer:"
    )


def answer(question: str) -> str:
    hits = retrieve(question)
    prompt = _build_prompt(question, hits)

    api_key = os.getenv("OPENAI_API_KEY")
    if not api_key:
        cites = ", ".join(f"{h['source_path']}#{h['chunk_seq']} ({h['score']:.2f})" for h in hits)
        return f"[no LLM key — retrieval only]\nTop chunks: {cites}\n\n{prompt}"

    from openai import OpenAI  # lazy import; optional dep

    client = OpenAI(api_key=api_key)
    resp = client.chat.completions.create(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": prompt}],
        temperature=0,
    )
    return resp.choices[0].message.content


if __name__ == "__main__":
    q = " ".join(sys.argv[1:]) or "What is this corpus about?"
    print(answer(q))
