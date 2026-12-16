# Qwen3-Embedding-0.6B — replacing MiniLM as the embedding capability (design, 2026-12-16)

Status: **step 4 built for the worker and OData, not deployed** (§7). **Step 1 done** (the fp32 artifact passes both gates). **Step 2 built**: the tokenizer
matches the reference on every case tested (§3.3). **Step 3 built on the CPU** (2026-12-16, §7):
the capability, both entry points and the query side of the `*_INDEX` kernels; the CUDA backend
is written but has never run. CPU speed is measured on the dev Mac only. Rulings marked ⚖ are the architect's
(2026-12-15/16).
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

Step 1 (2026-12-16, `dev/qwen3_embedding_export.py`, `dev/qwen3_embedding_gate.py`), same 124
cases, max 512 tokens, the model's own query prompt (§3.2):

| top-5 recall | head | named | real | tail | **all** |
|---|---|---|---|---|---|
| fp32 reference (sentence-transformers) | 0.94 | 0.93 | 1.00 | 0.88 | **0.92** |
| int8, dynamic quantisation, per-channel, MatMul only | 0.87 | 0.88 | 1.00 | 0.85 | **0.87** |

- The fp32 ONNX export matched the reference exactly: cosine 1.0000 on 424 texts.
- Dynamic int8 was rejected. Its cosine to fp32 had a median of 0.966 and a minimum of 0.91,
  and it gave up 5 of the 8 points Qwen gains over MiniLM.
- It took 1,622 s on the Mac CPU for the 10,737 chunks, so it showed no speed advantage either.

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
- ⚖ **D3: fp32** (2026-12-16, superseding INT8 after the step 1 gate, §1). One fp32 ONNX model
  file everywhere: worker, OData and bulk refreshes. The identity pins the weights, so every
  process that embeds for an index uses the same file. 2.4 GB of weights. fp16 was weighed and
  not taken: x86 has no fp16 arithmetic, ONNX Runtime's fp16 CPU coverage is partial, there is
  an overflow risk, and vectors would differ between ARM and x86.
- ⚖ **D4: 1024 dimensions.** No Matryoshka truncation. fp16 storage: 2 KB per row.
- ⚖ **D5: hard cutover.** We are the only known user. Indexes pinned to MiniLM refuse to bind
  (the existing identity check) until rebuilt. That breakage is accepted.
- ⚖ **D6: bulk refreshes run on a spot L4.** The CPU-VM detour existed only for int8. An fp32
  file runs on ONNX Runtime's CUDA backend as it is. Rebuild order: tarchia first (in use),
  then NVD.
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
- `load_qwen3_capability()` in `opteryx/types/vectors/embedding_capability.py` registers it.
  It is explicit, never automatic. An absent runtime or model fails loudly. There is no fallback
  to static-hash.

### 3.1 Model and pooling

- **Model:** Qwen3-Embedding-0.6B at a pinned revision, exported to fp32 ONNX (output
  `last_hidden_state`). The weights are in external data (`model.onnx.data`), since they are
  over protobuf's 2 GB limit. The script is `dev/qwen3_embedding_export.py`. The artifact is
  hosted at
  `gs://opteryx/models/Qwen3-Embedding-0.6B/97b0c614/` (uploaded 2026-12-16), laid out the
  way MiniLM's is. It holds the model, the tokenizer files, `SHA256SUMS`, and the upstream
  `README.md`, which carries the Apache-2.0 licence declaration; the repo has no LICENSE file.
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
- ◻ **The instruction text: the model's own `query` prompt**, verbatim from its
  sentence-transformers config: `Instruct: Given a web search query, retrieve relevant passages
  that answer the query\nQuery:`. The text follows with no space. Measured at 0.92 top-5 (§1),
  better than the tarchia-specific instruction's 0.88. One instruction serves every table.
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

⚖ **Native C++** (building it was ruled 2026-12-16). This matches the precedent: `minilm_native.cpp` already
hand-writes MiniLM's WordPiece. It keeps Rust and extra runtimes off the execution path.

- **Pre-split as a UTF-8 state machine, not a regex.** tyran cannot run this pattern: it matches
  bytes, refuses `\p{...}`, and has no lookahead, all by ruling (TYRAN §2, §4). Those rulings
  stand. The pattern is fixed, so a hand-written scanner is simpler than a general engine. The
  lookahead only means a whitespace run before a word gives up its last space to that word.
- **The reference mixes two Unicode versions.** Both were probed on 2026-12-16:
  - Its pre-split classifies by **Unicode 16.0**: letters new in 16.0 are letters, unassigned
    code points are not.
  - Its NFC (the `unicode-normalization-alignments` crate) knows **Unicode 9.0** only. Marks
    and decompositions assigned in 10.0 or later are left alone.
  - `\s` is the White_Space property: TAB, U+0085, NBSP and U+3000 are whitespace; U+001C,
    U+180E, U+200B and U+FEFF are not.
  - The contractions fold `ſ` (U+017F) to `s`.
  So RE2's tables (Unicode 14.0) would be wrong for both halves, and are not used.
- **Generated tables.** `dev/generate_qwen3_tokenizer_tables.py` writes
  `src/cpp/qwen3_tokenizer_tables.h`:
  - letters, numbers and whitespace from Unicode 16.0 (Python 3.14's `unicodedata`; the
    generator refuses another version);
  - NFC data from the same source, restricted to code points assigned by 9.0. The ages come from
    `DerivedAge.txt` 16.0.0, fetched at generation and checked against a pinned SHA-256. This is
    exact because normalisation data never changes once a character is assigned.
  Pure-ASCII text skips NFC.
- **Built:**
  - `src/cpp/qwen3_tokenizer.{hpp,cpp}`. It loads `tokenizer.json` with the vendored yyjson
    and refuses any file whose normaliser, pre-split pattern, model or post-processor differs
    from what it implements;
  - the `qwen3_native` extension, with a test binding for now;
  - `tests/embeddings/test_qwen3_tokenizer.py`.
  Identical ids to the reference on:
  - the constructed cases;
  - every tarchia opteryx_core fact and chunk (11.7k texts);
  - 220,000 fuzz texts across the scripts, marks, Hangul, presentation forms and Unicode 15/16
    letters.
  Before the 9.0 restriction, 604 of 20,000 fuzz texts differed and real text did not. NVD's
  descriptions are not yet in the corpus.
- **Invalid UTF-8** (a VARBINARY operand) has no reference behaviour, since the reference takes
  Python `str`. Each bad byte is one "other" character that NFC leaves alone.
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

The identity hashes `model.onnx`, `model.onnx.data` and the tokenizer files together, the way
MiniLM hashes `model.onnx` and `vocab.txt`. Accelerator and thread count are not part of it.

- On the CPU, vectors are byte-identical across thread counts (§5).
- The L4 (D6) runs different kernels, so its vectors match the CPU's to a tolerance, not to the
  byte. A table filled on the L4 is then queried on the CPU. This is the same file under the
  same identity, as MiniLM's CoreML and CPU are today. §5 gates the tolerance.
- CUDA's TF32 mode is turned off for this session. TF32 rounds fp32 matrix inputs to a 10-bit
  mantissa, and that would be a silent change of precision.

◻ **`max_tokens`: 512.** tarchia's chunks are ~200 tokens and NVD descriptions are short.
Cost grows with length, and whole-fact vectors measured worse anyway (§1). Text past the limit
is truncated, and the identity records the limit, as MiniLM's does.

## 4. Platform

| process | where | role | change |
|---|---|---|---|
| worker | n4a-standard-4, ARM (Axion), spot | fills embedding columns on write, a few rows at a time (~0.3 s per row) | Dockerfile: model stage, `load_qwen3_capability()` in `app/worker.py` |
| bulk refresh | spot `g2-standard-4` (1 × L4; ~$0.28/h spot, 2026-12-15) | full rebuilds: cutover, new scopes, NVD | an x86 + CUDA build of the worker image: onnxruntime-gpu and the CUDA backend in the capability (`accelerator="cuda"`). ◻ How the refresh job is routed to it is open (§8) |
| OData | Cloud Run, x86 | embeds the prompt at plan time (~0.1–0.3 s per prompt, estimated) | Dockerfile stage, `app/main.py`, memory sized for 2.4 GB of weights plus the runtime |

- **fp32 on CPU:** measured on the dev ARM machine and on an x86 box before the images change
  (§7, step 3). This is a fact for sizing, not a gate.
- **Image size:** 2.4 GB of weights per image, in the worker and OData. MiniLM is ~90 MB.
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
- **Model parity:** the artifact's vectors against the sentence-transformers fp32 reference,
  over every eval chunk and query (`dev/qwen3_embedding_gate.py`). ◻ Floor: cosine ≥ 0.999 per
  text. It is fp32 against fp32, so only an export or pooling fault falls below it. The same
  floor applies between the L4's and the CPU's vectors.
- **Recall gate:** the 124 eval cases, run locally on the artifact (step 1) and then through the
  engine (step 5). ◻ Accept if top-5 recall is ≥ 0.91, within a point of the measured 0.92.
- `make q`, `make slt`, `make ci` for sign-off.

## 6. Thresholds

`MATCH_THRESHOLD` (0.3 in the worker and OData images) and tarchia's `THRESHOLD` (0.35),
`FACTS_THRESHOLD` (0.3) and `search_chunks` default were all calibrated on MiniLM. They are
recalibrated on Qwen from two sets: the eval cases (relevant) and prompts about nothing in
memory (irrelevant). The method is tarchia's README: the floor sits between the lowest
relevant score and the irrelevant prompts' best scores. Until then, the eval's lowest hit score
(0.53, fp32) is the starting point, not a ruling.

## 7. Order of work

1. **Model artifact** ✅ (`dev/`; uploaded 2026-12-16):
   - export script (fp32);
   - model parity check;
   - recall gate run locally on the artifact;
   - upload to `gs://`.
   Needs no engine change.
2. **Tokenizer** ✅ (`qwen3_tokenizer.cpp`, `dev/generate_qwen3_tokenizer_tables.py`): built
   against the equality gate. Open: NVD descriptions in the corpus.
3. **Capability** (built 2026-12-16, except as marked):
   - ✅ `src/cpp/qwen3_native.cpp`: one ONNX session (fp32, CPU or CUDA), right padding,
     last-token pooling, L2 normalisation in double, fp16 packing; batches of 16 rows in
     token-length order. Kernels `draken_embed_qwen3` (documents) and `draken_embed_query_qwen3`
     (instruction + text). The width 1024 is a constant (D4): a model with another hidden size,
     other inputs or a non-fp32 output is refused at install.
   - ✅ `load_qwen3_capability(max_tokens=512, accelerator="cpu", threads=None)` in
     `embedding_capability.py`. The identity hashes `model.onnx`, `model.onnx.data` and
     `tokenizer.json` (the files the engine reads; `vocab.json`/`merges.txt` are not read).
     Installing takes 2.3 s on the M5 Pro, most of it hashing 2.4 GB. The thread count is an
     argument (None = cores allowed by affinity and cgroup quota), not an env var.
   - ✅ `register_embedding_capability` takes a required `query_kernel_ptr` and registers it as
     `draken_embed_query`. The core registers its static hash under both names
     (`kernel_registry.cpp`). MiniLM passes its one kernel twice, so its behaviour is unchanged.
   - ✅ The query side: the substitution is in `compiled_expression.pyx` (lowering), not the
     binder. `COSINE_SIMILARITY`/`COSINE_DISTANCE` `_INDEX` overloads and `_MATCH_AGAINST` take
     `draken_embed_query`. The `_TEXT` overloads and the embedding-column fill (INSERT, MERGE)
     keep `draken_embed`.
   - ✅ Tests: `tests/embeddings/test_qwen3_capability.py`, 10 tests, all pass locally. Parity is
     against `tests/embeddings/qwen3_reference.json`, written by `dev/qwen3_embedding_reference.py`
     with the gate's ONNX reference (11 texts as documents and as queries: empty, short, CJK,
     mixed scripts, an added token, a 700-word text truncated at 512). The test reads it in plain
     Python, so it needs no numpy. A missing model, a missing onnxruntime and an onnxruntime
     without its runtime library each fail the install. A constant operand embeds once: a
     400-word constant against 256 rows takes 4x one embedding of it, where per-row would be
     ~270x (the test's bound is 20x).
   - ✅ Measured: engine fp16 against the fp32 ONNX reference, minimum cosine 1.000000 (22 vectors).
     fp16 bytes identical at 1, 4 and 8 threads. A query differs from its document (cosine
     < 0.95). It equals, byte for byte, the document embedding of instruction + text. Query
     "dog" scores these documents: puppy 0.50, spreadsheet 0.15, invoice 0.16. The document
     "dog" scores puppy 0.87.
   - ⏳ The CUDA backend (`accelerator="cuda"`) is written but has **never run**: there is no GPU
     here. It uses `CUDAProviderOptionsV2` with `use_tf32=0`. A CUDA provider that fails to load
     fails the install. Nodes ONNX Runtime places on the CPU itself (shape ops) are not refused;
     see §8.
   - ✅ CPU speed on the dev Mac (M5 Pro: 6 performance + 12 efficiency cores, mains power,
     machine idle), 2026-12-16. The corpus was 1,000 tarchia opteryx_core texts (seed 0): mean
     184 tokens, median 160, 67 truncated at 512. Each run was one process through
     `embed_to_fp16_bytes`, the kernel's code path. Latencies are the median of 5.

     | threads | 1,000 texts | rows/s | 1 row (193 tok) | 8 rows (one of 512 tok) | 32 rows | query prompt (27 tok) | install |
     |---|---|---|---|---|---|---|---|
     | 4 | 95.9 s | 10.4 | 0.111 s | 2.27 s | 5.90 s | 0.021 s | 1.9 s |
     | 6 | 99.4 s | 10.1 | 0.114 s | 2.37 s | 5.86 s | 0.021 s | 1.7 s |
     | 18 (all) | 112.4 s | 8.9 | 0.115 s | 2.48 s | 6.57 s | 0.027 s | 1.8 s |

     - Throughput does not grow past 4 threads, and the efficiency cores make it worse (see the
       P/E-core trap).
     - ~2.3 TFLOP/s of fp32 on 4 threads is more than 4 NEON cores can give. This Mac's matrix
       units most likely do the work, which would explain why threads don't help.
     - So these numbers say nothing about Axion (Neoverse V2, no such units) or x86. Both must be
       measured there.
     - A batch pads to its longest row: one 512-token text makes 8 rows cost 2.3 s.
     - A query prompt (instruction + a short query, 27 tokens) takes ~0.02 s.
   - ✅ CPU speed on x86, 2026-12-16: the repro box (Intel i5-8500, 6 cores, AVX2, no
     AVX-512; Debian 12, onnxruntime 1.31.1). The tarchia texts stay off that box (it carries no
     real data). The corpus is a stand-in: 1,000 slices of `docs/*.md`, each cut to the token
     length of the matching tarchia text (999 of 1,000 exact).
     - On the Mac the stand-in took 96.6 s at 4 threads against 95.9 s for the tarchia texts.
       Another session's single-core compile overlapped the second half of that run.
     - So the two machines compare like for like.

     | machine, threads | 1,000 texts | rows/s | 1 row | 8 rows | 32 rows | query prompt | install |
     |---|---|---|---|---|---|---|---|
     | M5 Pro, 4 | 96.6 s | 10.4 | 0.110 s | 2.31 s | 5.83 s | 0.020 s | 1.8 s |
     | i5-8500, 4 | 656.1 s | 1.52 | 0.596 s | 15.8 s | 40.3 s | 0.117 s | 15.4 s |
     | i5-8500, 6 (all) | 528.8 s | 1.89 | 0.466 s | 13.0 s | 33.2 s | 0.098 s | 15.5 s |

     - x86 is ~6.8× slower than the Mac at 4 threads.
     - It does scale with threads (4 → 6: 1.24×), as the Mac does not. That is consistent with the
       Mac's matrix units doing its work.
     - On this box, a full tarchia rebuild (10.7k chunks) on the CPU would take ~1.6 h at 6
       threads; the L4 (D6) is for that.
     - An OData prompt is ~0.1 s on this CPU. Cloud Run's CPU is not this one and is unmeasured.
     - Install takes 15 s here, almost all of it hashing 2.4 GB of weights (that box's disk and
       SHA-256). That is a cold-start cost for OData; see §8.
   - ✅ ARM vs x86 vectors (same artifact, same 22 reference vectors as documents and queries):
     - not byte-identical: 0 of 22 rows equal;
     - minimum cosine between them 0.9999999967, largest element difference 6.1e-5 (about one
       fp16 step);
     - each machine against the fp32 reference: 0.99999998.
     A table filled on ARM (worker) and queried on x86 (OData) is therefore within tolerance.
     §3.4's "byte-identical across thread counts" holds on one machine, not across
     architectures. The x86 box passed all 8 tests in `test_qwen3_capability.py` (before the two above were added).
   - ⏳ CPU speed on Axion (the worker) and on Cloud Run's x86.
4. **Images:** worker and OData Dockerfiles and install calls. The L4 refresh image (§4).
   - ✅ Built 2026-12-16, not deployed. Core 0.10.19 (published 2026-12-16 18:54) names the
     function `install_qwen3_capability`; it was renamed `load_qwen3_capability` after that
     release. Both apps now pin 0.10.20, which carries the rename; commit them only once
     0.10.20 is in Artifact Registry. ⛔ Both repos release on every push to `main`
     (worker: release.yaml canary then promote; OData: deploy.yaml canary then gate), so
     committing these edits IS the cutover of step 5: commit both together, and only when the
     tarchia rebuild can follow.
   - worker.opteryx: a `qwen3` Dockerfile stage (the mirror at
     `gs://opteryx/models/Qwen3-Embedding-0.6B/97b0c614`, SHA-256-checked: model.onnx,
     model.onnx.data, tokenizer.json, plus README.md for the licence), `OPTERYX_QWEN3_MODEL_DIR`,
     `load_qwen3_capability()` in `app/worker.py`. `app/release_check.py` pins
     `QWEN3_IDENTITY` (`qwen3-embedding-0.6b:512:1024:instr-sha256:9fab7feb…:sha256:f78f768f…`).
     Its similarity bound changed: Qwen scores `dog`~`puppy` 0.866 and `dog`~`spreadsheet` 0.489
     (both as documents), so the old `unrelated < 0.4` would fail. It is now `related > 0.75` and
     `related − unrelated > 0.25`. CI (`tests.yaml`) fetches the model once and caches it
     (`actions/cache`, key names the commit), checking the SHA-256s every run. Tests: 416 pass
     against the core tree (the local site-packages engine is 0.10.13, and 0.10.19 has no macOS
     wheel); the engine-contract probe installs the real model and matches `QWEN3_IDENTITY`.
   - odata.opteryx: the same `qwen3` stage, `OPTERYX_QWEN3_MODEL_DIR`, and
     `load_qwen3_capability()` in the lifespan (`app/main.py`).
     `tests/test_search_execution.py` passes the new `query_kernel_ptr`. Suite: 2020 pass;
     2 fail on the `demo` workspace's anonymous read policy, unrelated to embeddings.
   - Kept for step 7: the MiniLM stages and `OPTERYX_MINILM_MODEL_DIR` stay in both images,
     unused. `MATCH_THRESHOLD` stays 0.3 until §6 recalibrates it.
   - Sizing, not measured in an image: both run with 16 GiB (fleet n4a-standard-4; OData Cloud
     Run, 6 CPU, minScale 0). onnxruntime holds 2.4 GB of weights for the life of the process,
     and the engine sizes its memory budgets (chunk cache, slab pool) from the whole container,
     not knowing about them. OData cold-starts, so it hashes 2.4 GB on every start (§8).
   - ✅ The L4 path, written 2026-12-16, never run (worker.opteryx). Routing (ruled): a `gpu`
     pool that no fleet node serves, and refresh job documents written straight into the queue,
     as the release canary does. jobs.opteryx is not involved.
     - `app/fleet/claim.py`: `gpu` joins `POOLS`.
     - `Dockerfile`: `--build-arg EMBEDDING_ACCELERATOR=cuda` (linux/amd64) installs
       onnxruntime-gpu 1.32.0 (built for CUDA 13, cuDNN 9) and NVIDIA's CUDA library wheels,
       pinned, `--no-deps`, registered with the dynamic loader. The default `cpu` build is the
       fleet image as before. The image sets `EMBEDDING_ACCELERATOR`; `app/worker.py` passes it
       to `load_qwen3_capability`, and unset is refused.
     - `deploy/fleet/startup.sh`: an optional `worker-gpus` metadata key installs Docker's GPU
       support (nvidia-container-toolkit, NVIDIA's apt repository) and runs the container with
       `--gpus`. Fleet nodes do not carry it.
     - `scripts/gpu_node.sh rebuild <node> <image> <principal> <view>...`: creates a spot
       g2-standard-4 on Google's Deep Learning VM image (Ubuntu 24.04, driver 580), with the
       fleet template's service account, subnet, config and secrets, `WORKER_POOLS=gpu` and
       billing events off. It queues the refreshes (`app/gpu_refresh.py`: as the principal, with
       their policies in each view's workspace), waits, and deletes the node however it ends.
     - Not done: no CI job builds the CUDA image (it is built by hand, as the Dockerfile says);
       `app.release_check` cannot run in it without a GPU. Not verified: the boot image family's
       docker and driver, nvidia-container-toolkit on it, mimalloc preloaded alongside CUDA, and
       the CUDA path itself (§8). Running it rents the L4: ask first.
5. **Cutover (D5):** deploy worker and OData together. Rebuild tarchia's scopes on the L4
   with `chunked`, then NVD if it has an index. Recalibrate thresholds (§6). Re-run the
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

- ◻ The instruction text: the model's own query prompt (§3.2).
- ◻ `max_tokens` = 512 (§3.4).
- ◻ Parity and recall-gate floors (§5).
- ⚖ How a refresh reaches the L4 (2026-12-16): the `gpu` pool, its jobs written straight into
  the queue (§7, step 4).
- Whether NVD has an embedding index at all: its schema shows no vector column, and index
  columns are not listed in schemas. Check before step 5.
- ◻ The CUDA session does not set `session.disable_cpu_ep_fallback`. With it set, any node on
  the CPU provider fails the session. ONNX Runtime places some shape nodes on the CPU itself,
  so it may refuse every transformer. Without it, a node the CUDA provider lacks runs on the
  CPU silently, in fp32 and correct, but slow. To be decided on the first L4 run.
- ◻ Batch size 16 on both CPU and CUDA (the gate's). The L4 likely wants larger batches; tune it
  on the first L4 run.
- Not measured:
  - fp32 speed on Axion, Cloud Run's x86 and the L4. Measured (§7, step 3): the dev Mac at
    ~10 rows/s on 4 threads, with a query prompt in ~0.02 s; an i5-8500 at 1.5–1.9 rows/s, with a
    prompt in ~0.1 s. The Mac does not stand in for Axion;
  - the tolerance between L4 and CPU vectors, and whether the CUDA path runs at all;
  - OData's cold start and memory with 2.4 GB of weights. Install, which includes hashing the
    weights for the identity, takes ~2 s on the M5 Pro and 15 s on the i5-8500. ◻ If Cloud Run
    is as slow, OData could take the identity's hash from the image (computed at build) rather
    than hashing at every cold start. That is an identity-trust change, so it is not done.
  Measured in step 3 (2026-12-16): parity, CPU thread-count identity, and the query/document
  split (§7).
