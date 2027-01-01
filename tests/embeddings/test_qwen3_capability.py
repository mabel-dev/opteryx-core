"""The Qwen3-Embedding capability, end to end, with the REAL model (docs/QWEN3_EMBEDDING_DESIGN.md §5).

Needs onnxruntime (`pip install --no-deps "onnxruntime>=1.30,<2"`) and the fp32 artifact
(model.onnx, model.onnx.data, tokenizer.json) in OPTERYX_QWEN3_MODEL_DIR. Run with
`make test-embeddings`. Without them these tests FAIL - they never skip.

Each test runs in a fresh interpreter: the capability is process-lifetime and refuses a width
change once planned, so it cannot share a process with the core 256-d static hash.
"""

import os
import subprocess
import sys

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../.."))
REFERENCE = os.path.join(os.path.dirname(__file__), "qwen3_reference.json")

PRELUDE = (
    f"import sys; sys.path.insert(1, {ROOT!r})\n"
    "import base64, hashlib, json, math, struct\n"
    "from opteryx.compiled.nanobind import qwen3_native\n"
    "def embed(texts, query):\n"
    "    raw = qwen3_native.embed_to_fp16_bytes(texts, query)\n"
    "    rows = struct.unpack(f'<{len(raw) // 2}e', raw)\n"
    "    return [rows[i * 1024:(i + 1) * 1024] for i in range(len(texts))]\n"
    "def cos(a, b):\n"
    "    return sum(x * y for x, y in zip(a, b)) / math.sqrt(sum(x * x for x in a) * sum(y * y for y in b))\n"
    "import opteryx\n"
    "from draken.morsels.morsel import Morsel\n"
    "def one(sql):\n"
    "    return Morsel.combine(list(opteryx.session().execute_to_morsels(sql)))\n"
)


def _run(body: str, install: str = "load_qwen3_capability()", env: dict = None) -> str:
    code = (
        f"import sys; sys.path.insert(1, {ROOT!r})\n"
        "from opteryx.types.vectors.embedding_capability import load_qwen3_capability, QWEN3_QUERY_INSTRUCTION\n"
        f"cap = {install}\n" + PRELUDE + body
    )
    done = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=600,
        env={**os.environ, **(env or {})},
    )
    assert done.returncode == 0, done.stderr  # includes a clean process exit
    return done.stdout


def test_capability_installs_with_identity():
    out = _run(
        "import hashlib\n"
        "print(cap.name, cap.dimensions)\n"
        "print(cap.identity)\n"
        "print(hashlib.sha256(QWEN3_QUERY_INSTRUCTION.encode()).hexdigest())\n"
    )
    head, identity, instruction_sha = out.strip().splitlines()
    assert head == "qwen3-embedding-0.6b 1024", out
    prefix = f"qwen3-embedding-0.6b:512:1024:instr-sha256:{instruction_sha}:sha256:"
    assert identity.startswith(prefix), out
    files_sha = identity[len(prefix):]
    assert len(files_sha) == 64 and int(files_sha, 16) >= 0, out


def test_parity_with_the_onnx_reference():
    """Engine vectors (fp16) against dev/qwen3_embedding_gate.py's ONNX reference (fp32), as
    documents and as queries, over short, long (truncated), multilingual and added-token
    texts. ◻ floor 0.999 (design §5)."""
    out = _run(
        f"ref = json.load(open({REFERENCE!r}))\n"
        "assert ref['instruction'] == QWEN3_QUERY_INSTRUCTION, 'fixture built with another instruction'\n"
        "def unpack(b):\n"
        "    raw = base64.b64decode(b)\n"
        "    return struct.unpack(f'<{len(raw) // 4}f', raw)\n"
        "worst = 1.0\n"
        "for query, key in ((False, 'documents'), (True, 'queries')):\n"
        "    for got, want in zip(embed(ref['texts'], query), ref[key]):\n"
        "        worst = min(worst, cos(got, unpack(want)))\n"
        "print(worst)\n"
    )
    assert float(out) >= 0.999, out


def test_query_and_document_entry_points():
    """A query is the instruction + the text embedded as one string (no space); a document is
    the text as is. The two differ, and a query equals the document embedding of the
    instruction-prefixed text, byte for byte."""
    out = _run(
        "texts = ['dog', 'where is the vector index design?']\n"
        "q = embed(texts, True)\n"
        "d = embed(texts, False)\n"
        "p = embed([QWEN3_QUERY_INSTRUCTION + t for t in texts], False)\n"
        "print(q == p, max(cos(a, b) for a, b in zip(q, d)))\n"
    )
    same, closest = out.split()
    assert same == "True", out
    assert float(closest) < 0.95, out


def test_core_capability_registers_one_kernel_under_both_names():
    code = (
        f"import sys; sys.path.insert(1, {ROOT!r})\n"
        "from draken.ops.kernels._kernel_registry import lookup_kernel\n"
        "print(lookup_kernel('draken_embed')[0] == lookup_kernel('draken_embed_query')[0])\n"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "True", done.stdout


def test_vectors_identical_across_thread_counts():
    """The thread count is not part of the identity: the bytes must not depend on it."""
    body = (
        "texts = ['dog', 'The quick brown fox jumps over the lazy dog.', 'Fail fast, fail clean.' * 20]\n"
        "print(hashlib.sha256(qwen3_native.embed_to_fp16_bytes(texts, False)"
        " + qwen3_native.embed_to_fp16_bytes(texts, True)).hexdigest())\n"
    )
    digests = {t: _run(body, install=f"load_qwen3_capability(threads={t})").strip() for t in (1, 4, 8)}
    assert len(set(digests.values())) == 1, digests


def test_text_cosine_embeds_both_sides_as_documents_and_nulls_stay_null():
    """COSINE between two unindexed texts has no query side (design §3.2). A NULL operand row
    gives NULL; a constant operand gives the same score as embedding it per row."""
    out = _run(
        "s = one(\"SELECT COSINE_SIMILARITY('dog', 'puppy') AS s\").column('s').to_pylist()[0]\n"
        "d = embed(['dog', 'puppy'], False)\n"
        "print(abs(s - cos(d[0], d[1])))\n"
        "r = one(\"SELECT COSINE_SIMILARITY(n, 'dog') AS s FROM (VALUES ('puppy'), (NULL), ('puppy')) AS t(n)\")"
        ".column('s').to_pylist()\n"
        "print(r[1] is None, r[0] == r[2], abs(r[0] - s))\n"
    )
    drift, row = out.strip().splitlines()
    assert float(drift) < 1e-3, out
    null_is_null, same, gap = row.split()
    assert null_is_null == "True" and same == "True" and float(gap) < 1e-6, out


def test_match_searches_an_embedding_index(tmp_path):
    """The read path: the index holds document vectors written at INSERT; MATCH and
    COSINE_DISTANCE/COSINE_SIMILARITY on the indexed column embed only the prompt, as a QUERY."""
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
        "print(q(\"SET match_threshold = 0.35; SELECT name FROM ws.w WHERE MATCH (name) AGAINST ('dog')\")"
        ".column('name').to_pylist())\n"
        "i = q(\"SELECT name, COSINE_SIMILARITY(name, 'dog') AS s FROM ws.w\")\n"
        "names = i.column('name').to_pylist()\n"
        "prompt = embed(['dog'], True)[0]\n"
        "docs = dict(zip(names, embed(names, False)))\n"
        "print(max(abs(a - cos(docs[n], prompt)) for n, a in zip(names, i.column('s').to_pylist())))\n"
    )
    nearest, matched, drift = out.strip().splitlines()
    # Measured 2026-12-16: query 'dog' vs documents puppy 0.50, spreadsheet 0.15, invoice 0.16.
    assert nearest == "puppy", out
    assert matched == "['puppy']", out
    # The index scores the stored document vectors against the QUERY embedding of the prompt.
    assert float(drift) < 1e-3, out


def test_missing_model_fails_loudly(tmp_path):
    code = (
        f"import sys; sys.path.insert(1, {ROOT!r})\n"
        "from opteryx.types.vectors.embedding_capability import load_qwen3_capability\n"
        "load_qwen3_capability()\n"
    )
    (tmp_path / "model.onnx").write_bytes(b"")
    for model_dir in ("", str(tmp_path)):  # unset; set but without model.onnx.data / tokenizer.json
        done = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, timeout=120,
            env={**os.environ, "OPTERYX_QWEN3_MODEL_DIR": model_dir},
        )
        assert done.returncode != 0 and "MissingDependencyError" in done.stderr, (model_dir, done.stderr)


def test_missing_onnxruntime_fails_loudly(tmp_path):
    """The model is present; onnxruntime is not installed, or is installed without its runtime
    library. Either way the install raises - it never falls back to the static hash."""
    broken = tmp_path / "broken"
    (broken / "onnxruntime" / "capi").mkdir(parents=True)
    (broken / "onnxruntime" / "__init__.py").write_bytes(b"")
    hide = (  # drop the site-packages that holds onnxruntime; opteryx needs nothing from it
        "import importlib.util, os\n"
        "site = os.path.dirname(next(iter(importlib.util.find_spec('onnxruntime').submodule_search_locations)))\n"
        "sys.path = [p for p in sys.path if p != site]\n"
    )
    for setup in (hide, hide + f"sys.path.insert(0, {str(broken)!r})\n"):
        code = (
            f"import sys; sys.path.insert(1, {ROOT!r})\n" + setup +
            "from opteryx.types.vectors.embedding_capability import load_qwen3_capability\n"
            "load_qwen3_capability()\n"
        )
        done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, timeout=120)
        assert done.returncode != 0, done.stdout
        assert "MissingDependencyError" in done.stderr and "onnxruntime" in done.stderr, done.stderr


def test_constant_operand_embeds_once():
    """A constant operand reaches the kernel as one physical value, so a long constant prompt
    costs one embedding however many rows it is compared with. Measured 2026-12-16: 4x one
    embedding; per row it would be about 270x. The column side is 256 short texts."""
    out = _run(
        "import time\n"
        "long = ' '.join(f'word{i}' for i in range(400))\n"
        "embed([long], False)\n"  # warm
        "t = time.perf_counter(); embed([long], False); once = time.perf_counter() - t\n"
        "sql = f\"SELECT COSINE_SIMILARITY(CAST(g AS VARCHAR), '{long}') AS s FROM generate_series(1, 256) AS g\"\n"
        "t = time.perf_counter(); r = one(sql).column('s').to_pylist(); spent = time.perf_counter() - t\n"
        "want = cos(embed(['7'], False)[0], embed([long], False)[0])\n"
        "print(len(r), abs(r[6] - want), spent / once)\n"
    )
    rows, drift, ratio = out.split()
    assert rows == "256" and float(drift) < 1e-3, out
    assert float(ratio) < 20, out


def test_a_repeated_query_comes_from_the_cache_and_the_oldest_is_dropped():
    out = _run(
        "first = embed(['brown dog'], True)\n"
        "assert qwen3_native.query_cache_hits() == 0\n"
        "assert embed(['brown dog'], True) == first and qwen3_native.query_cache_hits() == 1\n"
        "embed(['brown dog'], False)\n"
        "assert qwen3_native.query_cache_hits() == 1, 'documents are not cached'\n"
        "for i in range(128):\n"
        "    embed([f'prompt {i}'], True)\n"
        "assert embed(['brown dog'], True) == first and qwen3_native.query_cache_hits() == 1, 'evicted'\n"
        "print('ok')\n"
    )
    assert out.strip() == "ok", out
