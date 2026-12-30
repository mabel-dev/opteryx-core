"""Parity and recall gates for the Qwen3-Embedding artifact (docs/QWEN3_EMBEDDING_DESIGN.md §5).

Developer tooling: needs sentence-transformers, tokenizers, onnxruntime and numpy (pip).

    python dev/qwen3_embedding_gate.py <artifact_dir> <tarchia_export.json> <tarchia_eval_dir> <cache_dir>

<artifact_dir> is dev/qwen3_embedding_export.py's output (model.onnx + model.onnx.data, tokenizer
files). <tarchia_export.json> is {"facts": [...], "chunks": [{fact_id, chunk}]} for the store the
eval cases name (opteryx_core). Embeddings are cached in <cache_dir>, keyed by name only: clear it
after re-exporting.

Runs the artifact the way the engine will: the tokenizer's ids (the end-of-text token included),
right padding, the last real position, L2 normalisation. The reference is sentence-transformers
in fp32. The query instruction is the model's own `query` prompt.

Reports parity (per-text cosine of the artifact against the reference, every chunk and query)
and top-5 recall on the eval cases for both.
"""

import json
import os
import sys
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import onnxruntime as ort
import torch
from sentence_transformers import SentenceTransformer
from tokenizers import Tokenizer

REPO = "Qwen/Qwen3-Embedding-0.6B"
REVISION = "97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3"  # dev/qwen3_embedding_export.py
MAX_TOKENS = 512  # design §3.4 (◻)
BATCH = 16
PARITY_FLOOR = 0.999  # design §5 (◻): fp32 against fp32, so only export or pooling faults fall below
RECALL_FLOOR = 0.91  # design §5 (◻): within a point of the reference's measured 0.92


class OnnxEmbedder:
    def __init__(self, model_path: Path, tokenizer_path: Path):
        options = ort.SessionOptions()
        options.intra_op_num_threads = os.cpu_count()
        self.session = ort.InferenceSession(str(model_path), options, providers=["CPUExecutionProvider"])
        self.tokenizer = Tokenizer.from_file(str(tokenizer_path))
        self.tokenizer.enable_truncation(MAX_TOKENS)
        self.tokenizer.no_padding()

    def embed(self, texts: list) -> np.ndarray:
        encoded = [self.tokenizer.encode(t).ids for t in texts]
        out = np.zeros((len(texts), 1024), dtype=np.float32)
        order = sorted(range(len(texts)), key=lambda i: len(encoded[i]))
        for at in range(0, len(order), BATCH):
            rows = order[at:at + BATCH]
            width = max(len(encoded[i]) for i in rows)
            ids = np.zeros((len(rows), width), dtype=np.int64)
            mask = np.zeros((len(rows), width), dtype=np.int64)
            for r, i in enumerate(rows):
                ids[r, :len(encoded[i])] = encoded[i]
                mask[r, :len(encoded[i])] = 1
            hidden = self.session.run(None, {"input_ids": ids, "attention_mask": mask})[0]
            for r, i in enumerate(rows):
                vector = hidden[r, len(encoded[i]) - 1]
                out[i] = vector / np.linalg.norm(vector)
        return out


def cached(cache: Path, name: str, make) -> np.ndarray:
    path = cache / f"{name}.npy"
    if path.exists():
        return np.load(path)
    started = time.time()
    value = make()
    np.save(path, value)
    print(f"  {name}: {len(value)} texts in {time.time() - started:.0f}s", flush=True)
    return value


def top5(cases: list, chunk_fact: list, docs: np.ndarray, queries: np.ndarray) -> dict:
    groups = defaultdict(lambda: [0, 0])
    for case, row in zip(cases, queries @ docs.T):
        expect = case["expect"] if isinstance(case["expect"], list) else [case["expect"]]
        ranked = []
        for i in np.argsort(-row):
            if chunk_fact[i] not in ranked:
                ranked.append(chunk_fact[i])
                if len(ranked) == 5:
                    break
        hit = any(e in ranked for e in expect)
        for g in (case.get("where", "all"), "ALL"):
            groups[g][0] += hit
            groups[g][1] += 1
    return {g: hits / n for g, (hits, n) in groups.items()}


def main(artifact: Path, export: Path, eval_dir: Path, cache: Path) -> int:
    cache.mkdir(parents=True, exist_ok=True)
    chunks = json.loads(export.read_text())["chunks"]
    chunk_texts = [c["chunk"] for c in chunks]
    chunk_fact = [c["fact_id"] for c in chunks]
    cases = [json.loads(line) for name in sorted(os.listdir(eval_dir)) if name.endswith(".jsonl")
             for line in (eval_dir / name).read_text().splitlines() if line.strip()]

    reference = SentenceTransformer(REPO, revision=REVISION, device="mps" if torch.backends.mps.is_available() else "cpu",
                                    model_kwargs={"dtype": torch.float32})
    reference.max_seq_length = MAX_TOKENS
    query_texts = [reference.prompts["query"] + c["query"] for c in cases]
    onnx_model = OnnxEmbedder(artifact / "model.onnx", artifact / "tokenizer.json")

    print("embedding", flush=True)
    ref_docs = cached(cache, "ref_chunks", lambda: reference.encode(chunk_texts, batch_size=BATCH, normalize_embeddings=True))
    ref_queries = reference.encode([c["query"] for c in cases], prompt_name="query", normalize_embeddings=True)
    docs = cached(cache, "onnx_chunks", lambda: onnx_model.embed(chunk_texts))
    queries = onnx_model.embed(query_texts)

    cos = np.concatenate([(docs * ref_docs).sum(1), (queries * ref_queries).sum(1)])
    print("\nparity (cosine to the fp32 sentence-transformers reference)")
    print(f"  n={len(cos)}  min {cos.min():.5f}  p1 {np.percentile(cos, 1):.5f}  median {np.median(cos):.5f}")

    print("\ntop-5 recall")
    results = {"reference": top5(cases, chunk_fact, ref_docs, ref_queries),
               "artifact": top5(cases, chunk_fact, docs, queries)}
    groups = sorted(results["artifact"], key=lambda g: (g == "ALL", g))
    print("  " + " " * 11 + "".join(f"{g:>8s}" for g in groups))
    for name, r in results.items():
        print(f"  {name:11s}" + "".join(f"{r[g]:8.2f}" for g in groups))

    ok = bool(cos.min() >= PARITY_FLOOR) and results["artifact"]["ALL"] >= RECALL_FLOOR
    print(f"\n{'PASS' if ok else 'FAIL'}: parity floor {PARITY_FLOOR}, recall floor {RECALL_FLOOR}")
    return 0 if ok else 1


if __name__ == "__main__":
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    sys.exit(main(*(Path(a) for a in sys.argv[1:])))
