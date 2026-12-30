"""Write the parity fixture for tests/embeddings/test_qwen3_capability.py.

docs/QWEN3_EMBEDDING_DESIGN.md §5. Embeds a fixed set of texts, as documents and as queries
(the instruction prepended), with the ONNX reference in dev/qwen3_embedding_gate.py (HF
`tokenizers` ids, right padding, last real position, L2 normalisation, fp32). The test compares
the engine's vectors with these in plain Python, so the test needs no numpy or onnxruntime
Python package. Developer tooling: needs what the gate needs.

    python dev/qwen3_embedding_reference.py <artifact_dir> tests/embeddings/qwen3_reference.json

Re-run it when the artifact, the instruction or the texts change.
"""

import base64
import hashlib
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from qwen3_embedding_gate import OnnxEmbedder  # noqa: E402

# opteryx/types/vectors/embedding_capability.py QWEN3_QUERY_INSTRUCTION (◻, design §3.2).
INSTRUCTION = "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:"

TEXTS = [
    "",
    "dog",
    "puppy",
    "spreadsheet",
    "The quick brown fox jumps over the lazy dog.",
    "MATCH (col) AGAINST (str) is COSINE_SIMILARITY(col, str) >= threshold.",
    "Fail fast, fail clean. Never silently degrade behaviour.",
    "Qwen3 は因果的注意を持つデコーダーなので、最後の位置だけが全文を見ている。",
    "Ελληνικά, русский, العربية, हिन्दी — mixed scripts and 😀 emoji.",
    "text with an added token <|endoftext|> in the middle",
    # Over max_tokens (512): truncated, then <|endoftext|> appended.
    " ".join(f"word{i}" for i in range(700)),
]


def _b64(vector) -> str:
    return base64.b64encode(vector.astype("<f4").tobytes()).decode("ascii")


def main(artifact: Path, out: Path) -> None:
    model = OnnxEmbedder(artifact / "model.onnx", artifact / "tokenizer.json")
    documents = model.embed(TEXTS)
    queries = model.embed([INSTRUCTION + t for t in TEXTS])
    sums = (artifact / "SHA256SUMS").read_text()
    out.write_text(json.dumps({
        "source": "dev/qwen3_embedding_reference.py",
        "artifact_sha256sums_sha256": hashlib.sha256(sums.encode()).hexdigest(),
        "instruction": INSTRUCTION,
        "texts": TEXTS,
        "documents": [_b64(v) for v in documents],
        "queries": [_b64(v) for v in queries],
    }, indent=1) + "\n")
    print(f"wrote {out}: {len(TEXTS)} texts")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    main(Path(sys.argv[1]), Path(sys.argv[2]))
