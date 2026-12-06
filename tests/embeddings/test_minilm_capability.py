"""The MiniLM embedding capability, end to end, with the REAL model.

Needs onnxruntime (`pip install --no-deps "onnxruntime>=1.30,<2"`) and the all-MiniLM-L6-v2 weights in
OPTERYX_MINILM_MODEL_DIR. Run with `make test-embeddings`; excluded from the default
collection (pyproject norecursedirs) because the weights are not shipped. Without them these
tests FAIL — they never skip.

Each test runs in a fresh interpreter: the capability is process-lifetime and refuses a
width change once planned, so it cannot share a process with the core 256-d static hash.
"""

import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))


def _run(body: str) -> str:
    code = (
        f"import sys; sys.path.insert(1, {ROOT!r})\n"
        "from opteryx.types.vectors.embedding_capability import install_minilm_capability\n"
        "cap = install_minilm_capability()\n"
        "import opteryx\n"
        "from draken.morsels.morsel import Morsel\n"
        "def one(sql):\n"
        "    return Morsel.combine(list(opteryx.session().execute_to_morsels(sql)))\n" + body
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=300)
    assert done.returncode == 0, done.stderr   # includes a clean process exit
    return done.stdout


def test_capability_installs_with_identity():
    out = _run("print(cap.name, cap.dimensions, cap.identity.split(':sha256:')[0])")
    assert out.split() == ["minilm-l6-v2", "384", "minilm-l6-v2:256"], out


def test_text_cosine_is_semantic():
    out = _run(
        "a = one(\"SELECT COSINE_SIMILARITY('dog', 'puppy') AS s\").column('s').to_pylist()[0]\n"
        "b = one(\"SELECT COSINE_SIMILARITY('dog', 'spreadsheet') AS s\").column('s').to_pylist()[0]\n"
        "print(a, b)"
    )
    related, unrelated = (float(x) for x in out.split())
    assert related > 0.7 and unrelated < 0.4 and related > unrelated, out


def test_match_searches_an_embedding_index(tmp_path):
    """The read path with the real model: the index holds MiniLM vectors written at INSERT,
    MATCH and COSINE_DISTANCE read them and embed only the prompt, and the stored vectors
    score what embedding the text at query time would."""
    out = _run(
        "from opteryx.connectors import register_workspace\n"
        "from opteryx.connectors.local_store_connector import LocalStoreConnector\n"
        f"register_workspace('ws', LocalStoreConnector, store_root={str(tmp_path)!r})\n"
        "s = opteryx.session(user='a', access_policies=[{'pattern': '*', 'role': 'owner'}])\n"
        "def q(sql):\n"
        "    return Morsel.combine(list(s.execute_to_morsels(sql)))\n"
        "q('CREATE TABLE ws.w (name VARCHAR)')\n"
        "q('CREATE EMBEDDING INDEX name_embedding ON ws.w (name)')\n"
        "q(\"INSERT INTO ws.w (name) VALUES ('puppy'), ('spreadsheet'), ('invoice')\")\n"
        "print(q(\"SELECT name FROM ws.w ORDER BY COSINE_DISTANCE(name, 'dog') LIMIT 1\")"
        ".column('name').to_pylist()[0])\n"
        "print(q(\"SET match_threshold = 0.5; SELECT name FROM ws.w WHERE MATCH (name) AGAINST ('dog')\")"
        ".column('name').to_pylist())\n"
        "i = q(\"SELECT name, COSINE_SIMILARITY(name, 'dog') AS s FROM ws.w\")\n"
        "ti = {n: one(f\"SELECT COSINE_SIMILARITY('{n}', 'dog') AS s\").column('s').to_pylist()[0]"
        " for n in i.column('name').to_pylist()}\n"
        "print(max(abs(a - ti[n]) for n, a in zip(i.column('name').to_pylist(), i.column('s').to_pylist())))\n"
    )
    nearest, matched, drift = out.strip().splitlines()
    # dog/puppy > 0.7 and dog/spreadsheet < 0.4 (test_text_cosine_is_semantic).
    assert nearest == "puppy", out
    assert matched == "['puppy']", out
    # fp16 storage of the index against the query-time embedding: equal to ~3 decimals.
    assert float(drift) < 1e-3, out


def _run_cpu(body: str) -> str:
    """`body` in a fresh interpreter with MiniLM installed on the CPU - the production path
    (Linux workers have no CoreML), whatever platform the test runs on."""
    code = (
        f"import sys; sys.path.insert(1, {ROOT!r})\n"
        "from opteryx.types.vectors.embedding_capability import install_minilm_capability\n"
        "install_minilm_capability(accelerator='cpu')\n"
        "from opteryx.compiled.nanobind import minilm_native\n"
        "import math, resource, struct\n"
        "def embed(texts):\n"
        "    raw = minilm_native.embed_to_fp16_bytes(texts)\n"
        "    rows = struct.unpack(f'<{len(raw) // 2}e', raw)\n"
        "    return [rows[i * 384:(i + 1) * 384] for i in range(len(texts))]\n" + body
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=600)
    assert done.returncode == 0, done.stderr
    return done.stdout


def test_cpu_batches_return_every_row_in_place():
    """More texts than one CPU batch, of mixed lengths, in one call: each row comes back at
    its own position and equal to embedding that text alone. The rows are taken in length
    order internally, so a misplaced row would show here as a large difference."""
    out = _run_cpu(
        "words = 'the quick brown fox jumps over a lazy dog near quiet river banks'.split()\n"
        "texts = [' '.join(words[: 1 + i % len(words)] * (1 + i % 9)) + f' item {i}' for i in range(100)]\n"
        "together = embed(texts)\n"
        "alone = [embed([t])[0] for t in texts]\n"
        "print(max(abs(a - b) for x, y in zip(together, alone) for a, b in zip(x, y)))\n"
    )
    # fp16 rows; batch composition changes only the float summation order.
    assert float(out) < 2e-3, out


def test_cpu_memory_is_bounded_by_the_batch_not_the_call():
    """Regression for 2026-12-06: a materialized-view refresh embedded 10,587 ~200-token
    misses in ONE forward pass and the worker container (14.5 GB) was OOM-killed, losing its
    lease. 2,000 texts of 256 tokens in one call would need ~6 GB of attention scores alone
    in a single pass; batched, the peak stays a few hundred MB above the warm process."""
    out = _run_cpu(
        "def peak():\n"
        "    r = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss\n"
        "    return r if sys.platform == 'darwin' else r * 1024\n"
        "long = ' '.join(['memory'] * 300)\n"
        "embed([long] * 64)\n"
        "before = peak()\n"
        "rows = embed([long + f' {i}' for i in range(2000)])\n"
        "assert len(rows) == 2000 and all(math.isfinite(v) for v in rows[-1])\n"
        "print((peak() - before) / 2**20)\n"
    )
    assert float(out) < 1024, f"peak grew {out} MiB"
