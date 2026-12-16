# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""The active embedding capability — the ONE place the embedding width is decided.

VECTOR is not a type SQL can spell (architect ruling 2026-10-01): vectors are made by the
system, never typed. Text reaches an embedding through COSINE_SIMILARITY / COSINE_DISTANCE /
MATCH over text, and through the fill of a table's embedding column on every write
(docs/RAG_EMBEDDING_COLUMN_DESIGN.md), all of which call the registered `draken_embed`
kernel.

The core kernel (draken/ops/kernels/function_vector_distance.cpp) is the static hashed
projection: part of the zero-dependency core, a total function of its input, therefore
ALWAYS present. It is deliberately lexical, not semantic.

A semantic embedder is an *installable capability* that registers its own `draken_embed`
over the core one. Capability registration is the ONLY sanctioned way to change what an
embedding means. There is no provider sniffing on the execution path and no fallback:
whatever is registered when a query BINDS is what runs.

Contract for a capability:
  - Register during startup, BEFORE any query that embeds is planned. Re-registering with
    a different width once the width has been planned raises.
  - `dimensions` is what the kernel WILL produce, every time, for every input.
  - `identity` names the exact model (for MiniLM, the SHA-256 of its weights), so that a
    persisted index can refuse to be queried with a different model.
"""

import hashlib
import importlib.util
import os
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path

from opteryx.exceptions import InvalidConfigurationError

# The core kernels' registry names. A capability replaces both entries: documents (the text
# as is) and the query side of an embedding-index search (docs/QWEN3_EMBEDDING_DESIGN.md §3.2).
_EMBED_KERNEL_NAME = "draken_embed"
_EMBED_QUERY_KERNEL_NAME = "draken_embed_query"

# Width of the core static-hash embedding.
_CORE_DIMENSIONS = 256


@dataclass(frozen=True)
class EmbeddingCapability:
    """What an embedding currently means.

    `name` is for diagnostics. `identity` is the exact embedder: two capabilities with the
    same identity produce the same vector for the same text.
    """

    name: str
    dimensions: int
    identity: str


# The core's identity. An embedding column never pins it: it is lexical, and a table
# filled with it would read as semantic search that is not (RAG design §5.3).
CORE_EMBEDDING_IDENTITY = f"static-hash:{_CORE_DIMENSIONS}"

_CORE = EmbeddingCapability(
    name="static-hash", dimensions=_CORE_DIMENSIONS, identity=CORE_EMBEDDING_IDENTITY
)

_active: EmbeddingCapability = _CORE
# Set once the width has been baked into a plan. After that it is load-bearing for
# compiled bytecode and cannot change under it.
_width_observed: bool = False


def active_embedding_capability() -> EmbeddingCapability:
    """The capability embeddings currently resolve to. Never None — the core is always there."""
    return _active


# True inside `planning_only()`: what is planned here is never run in this process.
_planning_only: ContextVar = ContextVar("opteryx_embedding_planning_only", default=False)


@contextmanager
def planning_only():
    """Plan without the embedder a write would run with.

    A write into a table with an embedding column embeds its rows, so binding one checks
    that the embedder the table pinned is installed, and refuses otherwise. That check is
    for the process that RUNS the write. A process that only plans (`Session.plan`: an
    estimate of what running it would cost, taken by a service that submits the statement
    for a worker to run) never embeds a row, so it need not load the model to plan it.
    Inside this block the binder still checks the table's pinned identity is present; it
    no longer requires it to be installed. The worker, which runs the write, still does.
    """
    token = _planning_only.set(True)
    try:
        yield
    finally:
        _planning_only.reset(token)


def is_planning_only() -> bool:
    """Whether the current scope only plans: see `planning_only`."""
    return _planning_only.get()


def embedding_dimensions() -> int:
    """Width the active capability produces. Called at plan time; marks the width as committed."""
    global _width_observed
    _width_observed = True
    return _active.dimensions


def register_embedding_capability(
    name: str, dimensions: int, kernel_ptr: int, identity: str, *, query_kernel_ptr: int
) -> None:
    """Install `kernel_ptr` (documents) and `query_kernel_ptr` (the prompt of an
    embedding-index search) as the embedding kernels, replacing the core static-hash ones.

    Args:
        name: capability name, for diagnostics (e.g. "minilm-l6-v2").
        dimensions: the width this kernel produces — for every input, always.
        kernel_ptr: address of a `VecResult (*)(void*, const DrakenVector* const*, uint32_t)`
            C-ABI kernel. It must live for the process lifetime, and must honour the width
            handed to it in `vector_dim_ctx` or return an error sentinel.
        identity: the exact embedder (see EmbeddingCapability).
        query_kernel_ptr: the same contract, for the query side. A model with no query
            instruction passes `kernel_ptr` again.

    Raises:
        InvalidConfigurationError: on a bad width, or on a width change after the width has
            already been planned.
    """
    global _active

    if not isinstance(dimensions, int) or isinstance(dimensions, bool) or not (
        1 <= dimensions <= 65535
    ):
        raise InvalidConfigurationError(
            config_item="embedding_capability.dimensions",
            provided_value=repr(dimensions),
            valid_value_description="an integer width between 1 and 65535.",
        )
    if kernel_ptr == 0 or query_kernel_ptr == 0:
        raise InvalidConfigurationError(
            config_item="embedding_capability.kernel_ptr",
            provided_value="0",
            valid_value_description="a non-null C-ABI kernel address.",
        )
    if _width_observed and dimensions != _active.dimensions:
        raise InvalidConfigurationError(
            config_item="embedding_capability",
            provided_value=f"{name} (width {dimensions})",
            valid_value_description=(
                f"a capability of width {_active.dimensions} — embeddings have already been "
                "planned at that width in this process. Register the capability during "
                "startup, before any query that embeds is planned."
            ),
        )

    from draken.ops.kernels._kernel_registry import register_kernel

    register_kernel(_EMBED_KERNEL_NAME, kernel_ptr)
    register_kernel(_EMBED_QUERY_KERNEL_NAME, query_kernel_ptr)
    _active = EmbeddingCapability(name=name, dimensions=dimensions, identity=identity)


def _onnxruntime_library() -> Path:
    """The ONNX Runtime shared library inside the installed `onnxruntime` package.

    Located WITHOUT importing the package — only its native library is used. Install it with
    `pip install --no-deps "onnxruntime>=1.30,<2"`: its Python dependencies are never
    needed. The wheel ships exactly one runtime library in `capi/`
    (`libonnxruntime.so.<version>` on Linux, `libonnxruntime.<version>.dylib` on macOS).
    """
    from opteryx.exceptions import MissingDependencyError

    spec = importlib.util.find_spec("onnxruntime")
    if spec is None or not spec.submodule_search_locations:
        raise MissingDependencyError(
            "onnxruntime",
            hint="onnxruntime is not installed — install its native library with "
            '`pip install --no-deps "onnxruntime>=1.30,<2"` to use an ONNX embedding '
            "capability.",
        )
    capi = Path(next(iter(spec.submodule_search_locations))) / "capi"
    candidates = sorted(capi.glob("libonnxruntime.so.*")) + sorted(
        capi.glob("libonnxruntime.*.dylib")
    )
    if len(candidates) != 1:
        raise MissingDependencyError(
            "onnxruntime",
            hint=f"expected exactly one onnxruntime runtime library in {capi}, found "
            f"{[c.name for c in candidates]} — reinstall onnxruntime.",
        )
    return candidates[0]


def install_minilm_capability(max_length: int = 256, accelerator: str = None) -> EmbeddingCapability:
    """Make embeddings mean MiniLM (all-MiniLM-L6-v2) for the rest of this process.

    Needs onnxruntime's native library (`pip install --no-deps "onnxruntime>=1.30,<2"`)
    and the model, which is NOT shipped:
    download `model.onnx` + `vocab.txt` yourself (in a deployed image, at container build)
    and point `OPTERYX_MINILM_MODEL_DIR` at the directory. Call during startup, before any
    query that embeds is planned. Explicit by design: nothing installs it implicitly.

    `accelerator`: "coreml" runs the model on Apple's CoreML (the Mac GPU), "cpu" on the CPU.
    None means the platform's: CoreML on macOS (measured ~2x all CPU cores, identical
    output - see minilm_native.cpp), the CPU elsewhere. The SAME model file either way, so
    the embedding identity does not depend on it. CoreML that cannot be loaded raises; it
    never falls back to the CPU.

    Raises:
        MissingDependencyError: onnxruntime is not installed, or the model is absent.
        InvalidConfigurationError: embeddings were already planned at another width.
    """
    from opteryx.compiled.nanobind import minilm_native
    from opteryx.exceptions import MissingDependencyError

    configured = os.environ.get("OPTERYX_MINILM_MODEL_DIR", "").strip()
    if not configured:
        raise MissingDependencyError(
            "all-MiniLM-L6-v2",
            hint="the MiniLM model is not configured — download all-MiniLM-L6-v2 (model.onnx "
            "+ vocab.txt) and set OPTERYX_MINILM_MODEL_DIR to that directory.",
        )
    model_dir = Path(configured).expanduser()
    model_path = model_dir / "model.onnx"
    vocab_path = model_dir / "vocab.txt"
    if not model_path.is_file() or not vocab_path.is_file():
        raise MissingDependencyError(
            "all-MiniLM-L6-v2",
            hint=f"the MiniLM model is not present at {model_dir} (expected model.onnx and "
            "vocab.txt) — check OPTERYX_MINILM_MODEL_DIR.",
        )
    library = _onnxruntime_library()

    digest = hashlib.sha256()
    for path in (model_path, vocab_path):
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)

    if accelerator is None:
        accelerator = "coreml" if sys.platform == "darwin" else "cpu"
    if accelerator not in ("cpu", "coreml"):
        raise InvalidConfigurationError(
            config_item="accelerator",
            provided_value=repr(accelerator),
            valid_value_description='"cpu" or "coreml" (macOS only), or None for the platform\'s.',
        )
    if accelerator == "coreml" and sys.platform != "darwin":
        raise InvalidConfigurationError(
            config_item="accelerator",
            provided_value="coreml",
            valid_value_description="CoreML exists only on macOS; use \"cpu\".",
        )
    kernel_ptr, dimensions = minilm_native.install_embed_capability(
        str(library), str(model_path), str(vocab_path), max_length, accelerator
    )
    register_embedding_capability(
        "minilm-l6-v2",
        int(dimensions),
        int(kernel_ptr),
        identity=f"minilm-l6-v2:{max_length}:sha256:{digest.hexdigest()}",
        query_kernel_ptr=int(kernel_ptr),
    )
    return active_embedding_capability()


# ◻ (docs/QWEN3_EMBEDDING_DESIGN.md §3.2, awaiting a ruling): the model's own `query` prompt,
# verbatim from its sentence-transformers config. The query text follows with no space.
QWEN3_QUERY_INSTRUCTION = (
    "Instruct: Given a web search query, retrieve relevant passages that answer the query\nQuery:"
)


def install_qwen3_capability(
    max_tokens: int = 512, accelerator: str = "cpu", threads: int = None
) -> EmbeddingCapability:
    """Make embeddings mean Qwen3-Embedding-0.6B (fp32, 1024 dimensions) for the rest of
    this process. docs/QWEN3_EMBEDDING_DESIGN.md.

    Needs onnxruntime's native library (`pip install --no-deps "onnxruntime>=1.30,<2"`, or
    `onnxruntime-gpu` for "cuda") and the model, which is NOT shipped: the artifact
    (model.onnx, model.onnx.data, tokenizer.json) in the directory OPTERYX_QWEN3_MODEL_DIR
    names. Call during startup, before any query that embeds is planned. Explicit by design:
    nothing installs it implicitly, and nothing falls back to the static hash.

    Documents embed as they are; the prompt of a search over an embedding index embeds with
    QWEN3_QUERY_INSTRUCTION prepended (draken_embed_query).

    `max_tokens` (◻ 512): longer texts are truncated; part of the identity.
    `accelerator`: "cpu", or "cuda" (the L4 bulk refresh, TF32 off). The same model file
    either way, so the identity does not depend on it. A CUDA provider that cannot load
    raises; it never falls back to the CPU.
    `threads`: CPU intra-op threads; None means every core this process may use (affinity
    and cgroup quota). Not part of the identity: the vectors are the same at any count.

    Raises:
        MissingDependencyError: onnxruntime is not installed, or the model is absent.
        InvalidConfigurationError: a bad argument, or embeddings already planned at another width.
    """
    from opteryx.compiled.nanobind import qwen3_native
    from opteryx.exceptions import MissingDependencyError

    configured = os.environ.get("OPTERYX_QWEN3_MODEL_DIR", "").strip()
    if not configured:
        raise MissingDependencyError(
            "Qwen3-Embedding-0.6B",
            hint="the Qwen3 model is not configured — download the artifact (model.onnx, "
            "model.onnx.data, tokenizer.json) and set OPTERYX_QWEN3_MODEL_DIR to that directory.",
        )
    model_dir = Path(configured).expanduser()
    files = [model_dir / n for n in ("model.onnx", "model.onnx.data", "tokenizer.json")]
    missing = [f.name for f in files if not f.is_file()]
    if missing:
        raise MissingDependencyError(
            "Qwen3-Embedding-0.6B",
            hint=f"the Qwen3 model is not complete at {model_dir} (missing {missing}) — check "
            "OPTERYX_QWEN3_MODEL_DIR.",
        )
    if accelerator not in ("cpu", "cuda"):
        raise InvalidConfigurationError(
            config_item="accelerator",
            provided_value=repr(accelerator),
            valid_value_description='"cpu" or "cuda".',
        )
    if threads is not None and (isinstance(threads, bool) or not isinstance(threads, int) or threads < 1):
        raise InvalidConfigurationError(
            config_item="threads",
            provided_value=repr(threads),
            valid_value_description="a positive integer, or None for every available core.",
        )
    library = _onnxruntime_library()

    digest = hashlib.sha256()
    for path in files:
        with path.open("rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
    instruction_digest = hashlib.sha256(QWEN3_QUERY_INSTRUCTION.encode("utf-8")).hexdigest()

    kernel_ptr, query_kernel_ptr, dimensions = qwen3_native.install_embed_capability(
        str(library), str(files[0]), str(files[2]), max_tokens, accelerator, threads or 0,
        QWEN3_QUERY_INSTRUCTION,
    )
    register_embedding_capability(
        "qwen3-embedding-0.6b",
        int(dimensions),
        int(kernel_ptr),
        identity=f"qwen3-embedding-0.6b:{max_tokens}:{dimensions}:instr-sha256:{instruction_digest}"
        f":sha256:{digest.hexdigest()}",
        query_kernel_ptr=int(query_kernel_ptr),
    )
    return active_embedding_capability()
