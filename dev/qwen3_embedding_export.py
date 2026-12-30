"""Export Qwen3-Embedding-0.6B to the fp32 ONNX artifact the qwen3 embedding capability loads.

docs/QWEN3_EMBEDDING_DESIGN.md §3.1. Developer tooling: needs torch, transformers, onnx and
onnxruntime (pip), none of which the engine uses.

    python dev/qwen3_embedding_export.py <out_dir>

Writes to <out_dir>:
    model.onnx, model.onnx.data    fp32 (weights in external data: over protobuf's 2 GB limit),
                                   output `last_hidden_state`
    tokenizer.json, vocab.json, merges.txt, tokenizer_config.json
    SHA256SUMS

The revision is pinned: the files' SHA-256s become the embedding identity, so a re-export
from another revision is a different embedder, not an update.
"""

import hashlib
import shutil
import tempfile
import sys
from pathlib import Path

import onnx
import torch
from huggingface_hub import snapshot_download
from transformers import AutoModel

REPO = "Qwen/Qwen3-Embedding-0.6B"
REVISION = "97b0c614be4d77ee51c0cef4e5f07c00f9eb65b3"
TOKENIZER_FILES = ("tokenizer.json", "vocab.json", "merges.txt", "tokenizer_config.json")
OPSET = 18


class LastHidden(torch.nn.Module):
    """The transformer only: pooling (last token) and normalisation happen in the engine."""

    def __init__(self, model):
        super().__init__()
        self.model = model

    def forward(self, input_ids, attention_mask):
        return self.model(input_ids=input_ids, attention_mask=attention_mask).last_hidden_state


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def main(out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    source = Path(snapshot_download(REPO, revision=REVISION))

    model = AutoModel.from_pretrained(source, dtype=torch.float32, attn_implementation="eager").eval()
    ids = torch.tensor([[9707, 11, 1879, 0, 151643], [9707, 11, 151643, 151643, 151643]], dtype=torch.int64)
    mask = torch.tensor([[1, 1, 1, 1, 1], [1, 1, 1, 0, 0]], dtype=torch.int64)
    model_path = out / "model.onnx"
    # Over protobuf's 2 GB limit, so torch writes one external file per tensor; gather them into one.
    with tempfile.TemporaryDirectory() as raw:
        raw_path = Path(raw) / "model.onnx"
        torch.onnx.export(
            LastHidden(model), (ids, mask), str(raw_path),
            input_names=["input_ids", "attention_mask"], output_names=["last_hidden_state"],
            dynamic_axes={"input_ids": {0: "batch_size", 1: "sequence_length"},
                          "attention_mask": {0: "batch_size", 1: "sequence_length"},
                          "last_hidden_state": {0: "batch_size", 1: "sequence_length"}},
            opset_version=OPSET, dynamo=False,
        )
        onnx.save(onnx.load(str(raw_path)), str(model_path), save_as_external_data=True,
                  all_tensors_to_one_file=True, location="model.onnx.data")


    for name in TOKENIZER_FILES:
        shutil.copyfile(source / name, out / name)
    shipped = ["model.onnx", "model.onnx.data", *TOKENIZER_FILES]
    (out / "SHA256SUMS").write_text("".join(f"{sha256(out / n)}  {n}\n" for n in shipped))
    print((out / "SHA256SUMS").read_text(), end="")
    print(f"model.onnx.data {(out / 'model.onnx.data').stat().st_size / 1e6:.0f} MB")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(Path(sys.argv[1]))
