# Qwen3-Embedding-0.6B — replacing MiniLM as the embedding capability (design, 2026-12-16)

Status: **design, not built.** Rulings marked ⚖ are the architect's (2026-12-15/16).
Items marked ◻ are recommendations awaiting a ruling.

Related: [RAG_EMBEDDING_COLUMN_DESIGN.md](RAG_EMBEDDING_COLUMN_DESIGN.md) (embedding columns,
identity pinning, MATCH), [TYRAN_REGEX_ENGINE_DESIGN.md](TYRAN_REGEX_ENGINE_DESIGN.md).

## 1. Why

The semantic embedding capability today is all-MiniLM-L6-v2: 22M parameters, 384 dimensions,
reads at most 256 WordPiece tokens. tarchia is the one real user. Its stores are about 1,000
facts now and are expected to reach many thousands, where small recall gains compound.

Measured 2026-12-15, locally, on tarchia's eval cases (`tarchia/eval/*.jsonl`, 124 cases,
opteryx_core store: 1,006 facts, 10,737 chunks). Similarity only, no name boost. Local MiniLM
reproduced the engine's published numbers exactly (head 0.89, tail 0.79, named first-place
0.72, lowest hit score 0.37), so the harness is faithful.

| top-5 recall | MiniLM, chunks | Qwen3-0.6B, chunks, query instruction | Qwen3, chunks, no instruction | Qwen3, whole facts |
|---|---|---|---|---|
| head | 0.89 | 0.87 | 0.83 | 0.89 |
| tail | 0.79 | **0.85** | 0.82 | 0.70 |
| named | 0.82 | **0.90** | 0.88 | 0.72 |
| real (4 cases) | 0.75 | 1.00 | 1.00 | 1.00 |
| **all 124** | **0.84** | **0.88** | 0.85 | 0.79 |
| first place | 0.68 | **0.73** | 0.62 | 0.60 |

Qwen won 9 cases and lost 4 (net +5). What the numbers say:

- The gain depends on the query instruction (§3.2). Without it, Qwen is no better than MiniLM.
- A longer window does not replace chunking: one vector per whole fact scored worst.
- Scores sit higher: lowest correct hit 0.53 (MiniLM 0.37). Every threshold needs recalibrating (§6).

Cost, measured on an M5 Pro, 1,000 texts of 1 KB:

| | MiniLM | Qwen3-0.6B |
|---|---|---|
| CPU, 4 threads, fp32 | 6 s | 270 s (~45×, matching the compute ratio) |
| Mac GPU (10,737 chunks, 5.8 MB) | 17 s | 199 s |

⛔ Loaded in bf16 on CPU, Qwen took 435 s per 100 texts, 16× slower than fp32. Precision is a
measured choice per platform, never the library default.

## 2. Rulings

- ⚖ **D1: queries and documents are embedded differently.** Qwen expects an instruction
  before a query and none before a document. The capability has two entry points (§3.2).
- ⚖ **D2: the tokenizer must give exactly the model's tokens.** The reference is HF
  `tokenizers`. Building on its Rust crate was weighed against a native C++ implementation;
  see §3.3 for the recommendation and the equality gate either way.
- ⚖ **D3: INT8.** One int8 ONNX model file everywhere: worker, OData and bulk refreshes. The
  identity pins the weights, so every process that embeds for an index uses the same file.
- ⚖ **D4: 1024 dimensions.** No Matryoshka truncation. fp16 storage: 2 KB per row.
- ⚖ **D5: hard cutover.** We are the only known user. Indexes pinned to MiniLM refuse to bind
  (the existing identity check) until rebuilt. That breakage is accepted.
- ⚖ **D6: bulk refreshes run off the worker.** Following D3 (int8 is a CPU format), the
  bulk machine is a large spot **CPU** VM, not an L4: an L4 wants fp16, and ONNX Runtime's GPU
  path handles dynamic int8 poorly (from memory, not measured). Rebuild order: tarchia first
  (in use), then NVD.
- ⚖ **D7: MiniLM is deleted after cutover.** No dual-capability period beyond the cutover.

## 3. Shape

A new nanobind extension, `opteryx.compiled.nanobind.qwen3_native` (`src/cpp/qwen3_native.cpp`),
with the same structure as `minilm_native.cpp`:

- ONNX Runtime is dlopened from the `onnxruntime` pip package (installed `--no-deps`), never
  linked. Only the headers in `third_party/onnxruntime` are vendored.
- One process-lifetime session, never destroyed (the existing `minilm_native.cpp` note about
  onnxruntime's statics applies).
- C-ABI kernels returning `VecResult` of `DRAKEN_VECTOR_FP16`, width 1024. They embed the K
  physical values, then gather through `selection` (the uniform `data[selection[i]]` read).
  Null in, null out. No Python on the path, GIL released.
- `install_qwen3_capability()` in `opteryx/types/vectors/embedding_capability.py` registers it.
  It is explicit, never automatic. An absent runtime or model fails loudly. There is no fallback
  to static-hash.

### 3.1 Model and pooling

- **Model:** Qwen3-Embedding-0.6B exported to ONNX (output `last_hidden_state`), then
  dynamically quantised to int8 (weights int8, activations quantised at run time). Both steps
  are a script in `dev/`. The artifact is hosted at
  `gs://opteryx/models/qwen3-embedding-0.6b/<sha>/`, pinned the way MiniLM's is.
  `OPTERYX_QWEN3_MODEL_DIR` points at it.
- **Pooling: last token.** Qwen is a decoder with causal attention, so only the final position
  has seen the whole text. This differs from MiniLM, which mean-pools. Within a padded batch the
  kernel reads each row's last real position (or pads on the left and reads the final column).
  Rows are L2-normalised, then converted to fp16.
- **Batching:** keep MiniLM's CPU scheme: fixed-size batches in token-length order, each padded
  only to its own longest row.

### 3.2 Two entry points (D1)

| entry | input | used by |
|---|---|---|
| `draken_embed` (document) | the text as is | filling an embedding column on write; COSINE over text with no index |
| `draken_embed_query` | `INSTRUCTION + text` | the prompt side of the `*_INDEX` kernels: `MATCH`, `COSINE_SIMILARITY` and `COSINE_DISTANCE` on an indexed column, and OData `$search` |

- COSINE between two unindexed text expressions has no query side, so both sides use the
  document embedding.
- The registry gains one kernel name, `draken_embed_query`. The core static-hash capability
  registers the same kernel under both names, so its behaviour does not change.
- ◻ **The instruction text.** The 0.88 above used a tarchia-specific instruction: "Given a
  question from a developer, retrieve the project memory note that answers it". The engine
  needs one instruction for every table. Recommend Qwen's general retrieval instruction ("Given a
  web search query, retrieve relevant passages that answer the query", with "web" dropped), and
  re-measuring the eval with it before ratifying.
- The instruction is part of the identity (§3.4): changing it changes every query vector.

### 3.3 Tokenizer (D2)

Qwen's tokenizer works in three stages:

1. **NFC normalisation.**
2. **Pre-split** with a fixed pattern over Unicode letters (`\p{L}`), numbers (`\p{N}`),
   punctuation and whitespace. It also handles English contractions case-insensitively and uses
   one lookahead (`\s+(?!\S)`).
3. **Byte-level BPE:** bytes are mapped to the GPT-2 byte alphabet, then merged by rank over a
   151k vocabulary.

Then the end-of-text handling the reference tokenizer applies (verified by the equality gate,
not assumed).

Options considered:

| option | exact by | new dependencies |
|---|---|---|
| HF `tokenizers` crate, behind a Rust staticlib with a C ABI | being the reference | a second Rust crate beside `compute` (which is pyo3 + `sqlparser` from crates.io); ~a dozen crates.io deps (`fancy-regex` backend, not `onig`); C++/Rust link in the wheel builds |
| `tokenizers-cpp` (mlc-ai) | wrapping the same crate | as above, plus the wrapper |
| ONNX Runtime Extensions | its converted graph | a second dlopened native library |
| llama.cpp | being a full Qwen runtime | a large, fast-moving vendored C++ tree and GGUF weights instead of ONNX |
| **native C++ in `qwen3_native.cpp`** | **the equality gate below** | **NFC tables only** |

◻ **Recommendation: native C++.** This matches the precedent: `minilm_native.cpp` already
hand-writes MiniLM's WordPiece. It keeps Rust and extra runtimes off the execution path.

- **Pre-split as a UTF-8 state machine, not a regex.** tyran cannot run this pattern: it matches
  bytes, refuses `\p{...}`, and has no lookahead, all by ruling (TYRAN §2, §4). Those rulings
  stand. The pattern is fixed, so a hand-written scanner is simpler than a general engine. The
  lookahead only means a whitespace run before a word gives up its last space to that word.
- **Character classes from the vendored RE2 tables.** `third_party/re2/re2/unicode_groups.cc`
  holds generated code-point ranges for every Unicode category. L and N are a binary search over
  those ranges. RE2 already ships in `opteryx_core`, and `qwen3_native` lives there too, so the
  standalone rugo wheel is unaffected.
- **NFC from generated tables.** Neither RE2 nor `utf8h` carries composition data. A generator
  in `dev/` builds the tables from Unicode data, the same pattern as RE2's
  `make_unicode_groups.py`. Pure-ASCII text is already NFC, so normalisation runs only when a
  non-ASCII byte is present.
- **BPE:** `vocab.json` and `merges.txt` are loaded at install, giving a hash map of merge
  ranks and the standard lowest-rank-first merge within each pre-split piece.
- **The equality gate, whichever option is built:** token ids identical to HF `tokenizers`
  across every tarchia fact and chunk in every scope, all ~450k NVD descriptions, and a
  constructed Unicode set (combining marks, CJK, emoji, mixed scripts, contractions, whitespace
  runs, empty string). Any mismatch fails the build's test. Nothing is "close enough".

### 3.4 Identity

```
qwen3-embedding-0.6b:<max_tokens>:1024:instr-sha256:<instruction>:sha256:<model + tokenizer files>
```

The identity hashes the weights and the tokenizer files together, the way MiniLM hashes
`model.onnx` and `vocab.txt`. Accelerator and thread count are not part of it: the same file
must give the same vectors on every device (§5 tests this).

◻ **`max_tokens`: 512.** tarchia's chunks are ~200 tokens and NVD descriptions are short.
Cost grows with length, and whole-fact vectors measured worse anyway (§1). Text past the limit
is truncated, and the identity records the limit, as MiniLM's does.

## 4. Platform

| process | where | role | change |
|---|---|---|---|
| worker | n4a-standard-4, ARM (Axion), spot | fills embedding columns on write, a few rows at a time (~0.3 s per row) | Dockerfile: model stage, `install_qwen3_capability()` in `app/worker.py` |
| bulk refresh | ◻ a large spot Axion VM (e.g. C4A, up to 72 vCPU), same image | full rebuilds: cutover, new scopes, NVD | the worker image on a bigger machine. ◻ How the refresh job is routed to it is open (§8) |
| OData | Cloud Run, x86 | embeds the prompt at plan time (~0.1–0.3 s per prompt, unmeasured on int8) | Dockerfile stage, `app/main.py`, memory sized for the model |

- **Int8 on CPU:** ONNX Runtime has int8 kernels for ARM64 and for AVX2/AVX-512. Measured
  numbers on the dev ARM machine and on an x86 box are a gate before the images change (§7, step 3).
- **Threads:** `cpu_embed_threads()` in `minilm_native.cpp` already sizes the pool to the
  cgroup or affinity mask. Reuse it.

## 5. Testing

- `tests/embeddings/test_qwen3_capability.py`, mirroring `test_minilm_capability.py`:
  - width and identity;
  - document vs query vectors differ, and the core capability's two names agree;
  - vectors byte-identical across thread counts;
  - null and constant operands (a constant embeds once);
  - a missing runtime, model or tokenizer fails loudly.
  Runs under `make test-embeddings`.
- **Tokenizer equality gate** (§3.3), in `tests/embeddings/`. The corpora come from `dev/`.
- **Model parity:** int8 vectors against the sentence-transformers fp32 reference on the eval
  texts. ◻ Floor: cosine ≥ 0.99 per text. Int8 is not bit-equal to fp32; the recall gate below
  is what decides.
- **Recall gate:** the 124 eval cases through the engine (not locally) with the int8 model.
  ◻ Accept if top-5 recall is ≥ 0.87, within a point of the measured 0.88.
- `make q`, `make slt`, `make ci` for sign-off.

## 6. Thresholds

`MATCH_THRESHOLD` (0.3 in the worker and OData images) and tarchia's `THRESHOLD` (0.35),
`FACTS_THRESHOLD` (0.3) and `search_chunks` default were all calibrated on MiniLM. They are
recalibrated on Qwen int8 from two sets: the eval cases (relevant) and prompts about nothing in
memory (irrelevant). The method is tarchia's README: the floor sits between the lowest
relevant score and the irrelevant prompts' best scores. Until then, the eval's lowest hit score
(0.53, fp32) is the starting point, not a ruling.

## 7. Order of work

1. **Model artifact** (`dev/`):
   - export and int8 quantisation script;
   - model parity check;
   - recall gate run locally with the int8 file and the general instruction (§3.2);
   - upload to `gs://`.
   Needs no engine change.
2. **Tokenizer** (`qwen3_native.cpp`, `dev/` NFC generator): built against the equality gate.
3. **Capability:**
   - ONNX session, last-token pooling, the two entry points, `install_qwen3_capability()`;
   - `draken_embed_query` in the registry and in the binder's `*_INDEX` substitution;
   - tests (§5);
   - CPU numbers on ARM (dev) and x86.
4. **Images:** worker and OData Dockerfiles and install calls. Bulk-refresh machine (§4).
5. **Cutover (D5):** deploy worker and OData together. Rebuild tarchia's scopes on the bulk
   machine with `chunked`, then NVD if it has an index. Recalibrate thresholds (§6). Re-run the
   recall gate against the live engine.
6. **tarchia** (its repo):
   - thresholds;
   - `odata.search_text` lowercases prompts, which was safe only because MiniLM is uncased.
     Qwen is case-sensitive, so the AND/OR/NOT escaping needs another way;
   - `chunks.py` estimates WordPiece tokens against a 256-token window. Keep chunking (§1)
     and re-derive the budget from Qwen's tokenizer and `max_tokens`.
7. **Delete MiniLM (D7):**
   - `src/cpp/minilm_native.cpp` and its `setup.py` extension;
   - `install_minilm_capability`;
   - `tests/embeddings/test_minilm_capability.py`;
   - the Dockerfile stages and `OPTERYX_MINILM_MODEL_DIR`;
   - the hosted model;
   - MiniLM references in `RAG_EMBEDDING_COLUMN_DESIGN.md` and `config.py`.

## 8. Open points

- ◻ The instruction text (§3.2).
- ◻ The tokenizer: native C++ (§3.3).
- ◻ `max_tokens` = 512 (§3.4).
- ◻ Parity and recall-gate floors (§5).
- ◻ The bulk machine type, and how a refresh job reaches it rather than the regular fleet (§4).
  Today every trigger job runs on the worker fleet.
- Whether NVD has an embedding index at all: its schema shows no vector column, and index
  columns are not listed in schemas. Check before step 5.
- Not measured: int8 speed on Axion and x86, the int8 quality loss, OData cold start with the
  model. Steps 1 and 3 measure them.
