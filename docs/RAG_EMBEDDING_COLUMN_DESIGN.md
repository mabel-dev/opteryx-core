# Stored embeddings for RAG retrieval — embedding column in the data file

**Status:** DRAFT for architect ruling. Nothing is built. Decisions are in §11.
**Date:** 2026-12-04. **rev 2** 2026-12-04: the embedding column is not hidden; it is
**invisible**: left out of `SELECT *` but selectable by name, the MySQL/Oracle invisible-column and
Trino hidden-column (`$path`) pattern (architect ruling). In the file it is an ordinary standard column:
Iceberg v4 (`vector(E, D)`, PR #18416) and Delta's RFC #8392 both treat a vector as a normal field. The
carry-forward hash column is dropped (§4.3).
**Replaces:** the October `.vidx` / IVF vector index programme. Building and reading the index were too
slow and anything non-trivial timed out; its code and design docs were deleted on 2026-12-04 (D-8).
This document does not revive it.
**Rests on:** the 2026-12-04 ruling that embeddings in Parquet are written as `FINITE_VECTOR(n)`
(parquet-format #624, merged 2026-11-10), with the Iceberg risk accepted.

---

## 0. Summary

Retrieval (OData `$search`, tarchia recall) should rank documents by MiniLM similarity without
embedding the documents at query time. Today every `$search` embeds every row's text on Cloud Run.
That is ~0.29 s per pass; it was two passes before the OData rewrite and is one after it.

The design:

- **The vectors live in the data file**, as an ordinary column next to the text column they were
  made from. The column is a Parquet `FINITE_VECTOR(384)` of `FLOAT16` elements, which is draken's
  `VECTOR_FP16`. A read is one more column chunk in the scan OData already does. There is no
  index file, no second object, and no index build job.
- **The vectors are made when the data is written**, on the worker fleet: it is long-lived, it
  already costs money, and MiniLM stays loaded there. A write embeds only text it has not seen.
  Unchanged rows carry their vectors forward from the previous file.
- **The prompt is embedded on the worker too.** OData asks a worker for the prompt's vector and
  plans the query with that vector as a constant. OData stays a cheap Cloud Run service: no model
  and no cold-start load.
- **Search stays exact.** It is a brute-force similarity over the stored vectors: 384 multiply-adds
  per row against a 768-byte vector, no approximation, no ANN.

This reverses rev 2 of the shelved design ("vectors never reach a data file"). §3 says why; it
needs the architect's ruling (D-1).

---

## 1. The problem, measured

Production, `odata.opteryx.app`, `current_facts` (987 rows, 3.73 MB of body text, median 2.4 KB,
max 92 KB). 8 interleaved reps, medians, 2026-12-04:

| request                                   | time    |
|-------------------------------------------|---------|
| `$select=id&$top=1` (fixed floor)         | 0.230 s |
| tarchia's recall shape, no `$search`      | 0.254 s |
| tarchia's recall request with `$search`   | 0.862 s |

`$search` cost ~0.58 s: two embedding passes of ~0.29 s each. Locally (M5) one pass over the same
bodies costs 81 ms, ~78 µs per row: Cloud Run is ~3.5x slower on this kernel.

The OData rewrite (top-k first, MATCH over the page) removes one pass. It is built and tested but
not deployed, and is expected to bring the request to ~0.57 s (unmeasured). The remaining pass
grows with the table: at 10k rows it is ~3 s on Cloud Run; at 100k, ~30 s. That is the same
failure as October, timeouts on anything non-trivial, reached by a different road.

The embedder in production is the static-hash embedder (lexical, 256-d). RAG retrieval wants
MiniLM (semantic, 384-d), which costs more per row than static-hash, not less. Embedding at query
time does not scale with either.

---

## 2. Why the October design failed, and what this one changes

As reported by the architect: index builds and index reads were both crippling, and anything
non-trivial timed out. The structural causes this design removes:

| October                                          | This design                                       |
|--------------------------------------------------|---------------------------------------------------|
| A separate `.vidx` per data file: more objects, more GETs on a cold read | One more column chunk in the file already read |
| An index build after the write (sync or async) re-reading the data | Vectors written in the same pass as the data |
| A rebuild embedded all the text again               | Only new text is embedded; unchanged rows carry forward (§5.2) |
| IVF-flat: training, partitions, `nprobe`, a cost model | None. Exact brute force over 768-byte vectors |
| Routing only `ORDER BY COSINE_DISTANCE … LIMIT k`  | Any expression over the search column's similarity (§6.2) |

Brute force is a deliberate choice for the sizes in sight (1k–100k rows per table). At 100k rows the
scan is 77 MB of vectors and ~38M multiply-adds. That is bounded by the read, not the arithmetic.
ANN is not designed here; it would become a question only above that size, with numbers.

---

## 3. Why the vectors go in the data file (reverses rev 2)

Rev 2 kept vectors out of data files so that the index stayed disposable and rebuildable from the
text. That stays true here:

- The column is **derived**. The system fills it from a declared source column with a named
  embedder, and it can always be rebuilt from the text.
- **It is an invisible column.** `SELECT *` leaves it out; SQL can name it (`SELECT body_embedding`,
  `COSINE_DISTANCE(body_embedding, …)`). This is the MySQL/Oracle invisible-column and Trino
  hidden-column pattern. Being nameable makes VECTOR a type users can see in tables, which reverses
  D-1 of the shelved design (VECTOR is not user-land).
- **Invisibility is Opteryx's, not the file's.** In the file it is a standard `FINITE_VECTOR` field,
  and Iceberg v4 maps it to `vector(float16, 384)`. An outside engine reading the files shows it
  like any other column.
- **The system writes it.** Writes to a table that declares the column fill it (§5). Supplying your
  own vectors through `INSERT` is out of scope (§9).
- **OData is short-lived.** Cloud Run instances start cold, so every request has to be fast from a
  cold process. The cheapest cold read of the vectors is a column chunk in a file the scan already
  opens. Any separate store costs at least one more round trip per cold request.
- **No extra garbage collection.** A sidecar has to be kept in step with its data file through
  compaction, deletes and GC; that was §5.4–5.7 of the shelved design. A column in the file has the
  file's lifecycle for free.

The cost: every data file of a table with an embedding column is ~768 bytes per row bigger
(`current_facts`: +0.76 MB on 3.7 MB of text, ~20%), and it is billed as such (the shelved D-13
billed index storage at logical bytes; here it is just data).

---

## 4. The stored form

### 4.1 Parquet schema

```
optional group <source>_embedding (FINITE_VECTOR(384)) {     // ConvertedType LIST too
  repeated group list {
    required fixed_len_byte_array(2) element (FLOAT16);
  }
}
```

- **The element type is `FLOAT16`.** It is `VECTOR_FP16` exactly, the one embedding tag draken
  carries, so a read needs no conversion. It is half the bytes of `FLOAT`. Iceberg's v4 draft
  lists `float16` as a vector element type; Delta's RFC does not yet, and fewer outside readers
  decode `FLOAT16` than `FLOAT` (D-3).
- **The vector is nullable** (`optional` outer group). A row with an empty or absent source text has
  a NULL vector, never a zero vector. A zero vector would give similarity 0 against everything,
  which is a silent answer.
- **The contract is enforced on write.** The spec says a writer MUST guarantee exactly
  `num_elements` elements, all present and all finite. A NaN or ±Inf from the embedder is a hard
  write error, never a dropped row.
- **Name:** the index name given to `CREATE EMBEDDING INDEX` (§5.1, D-9); the examples here use
  `body_embedding`.

### 4.2 Footer metadata (key-value, per file)

| key                          | value                                                     |
|------------------------------|-----------------------------------------------------------|
| `opteryx.embedding.source`   | source column name                                        |
| `opteryx.embedding.identity` | the embedder's identity, e.g. `minilm-l6-v2:256:sha256:…` |
| `opteryx.embedding.chunking` | `none` in v1 (§7)                                         |

The identity is the existing `EmbeddingCapability.identity`
(`opteryx/types/vectors/embedding_capability.py`). Two embedders with the same identity give the
same vector for the same text. A query compares identities and refuses a mismatch (§6.3).

### 4.3 Carry-forward key: none stored

rev 1 stored an 8-byte text hash per row in a second hidden column, so a rewrite could find
reusable vectors without reading old text. It could be invisible too, but it is one more column
every file carries and every outside reader shows, to save work that is off the query path. Instead a rewrite reads the old files' source text and vectors and hashes the text
then (§5.2). That costs reading the old text on the worker, off the query path: for
`current_facts`, 3.7 MB of text plus 0.76 MB of vectors per refresh.

---

## 5. Write path

### 5.1 Declaring it

An index statement (D-9):

```sql
CREATE EMBEDDING INDEX body_embedding ON t (body);
DROP EMBEDDING INDEX body_embedding ON t;   -- DROP INDEX body_embedding ON t also works
```

The index IS the column: `CREATE` adds the invisible VECTOR column named after the index, with
purpose `{"type": "vector_index", "describes": "body"}`, and sets the table properties
`embedding_column` = `body` and `embedding_identity` = the embedder installed now, in one snapshot.
`DROP` removes the column and both properties in one snapshot. A table has at most one. Those two
properties are written only by the index: `SET` / `UNSET TBLPROPERTIES` refuse them, and
`DROP COLUMN` / `RENAME COLUMN` / `ALTER COLUMN` refuse both the index column and the text column it
describes. `SHOW CREATE TABLE` leaves the column out of `CREATE TABLE` and emits the
`CREATE EMBEDDING INDEX` after it.

Declaring it does not rewrite anything. New files carry the column. Files written before the
index was created have no vectors; §6.3 covers how that surfaces.

Why not `VECTOR INDEX`: in SQL Server, Oracle and MariaDB that is an approximate-search index over a
vector column the user filled; ours fills its own column from text. `SEMANTIC` is SQL Server's
statistical key-phrase search.

### 5.2 Filling it

Every write to a table that declares an embedding column (INSERT, CTAS, materialized-view refresh,
compaction) fills the embedding column:

1. Hash every source text (8 bytes, native).
2. Look up the hash in the **carry-forward map**, built by hashing the source column of the files
   the write replaces and pairing each hash with that row's `<source>_embedding`. For a materialized-view
   refresh (`truncate_and_add_files` via `replace_relation`) those are the previous snapshot's
   files. For compaction they are its inputs, so compaction never embeds: the shelved D-14
   ruling holds.
3. Embed only the misses, in batches, with the installed embedder.
4. Write the vector and hash columns with the data.

`INSERT INTO t SELECT ... FROM s` that copies the whole of `s` (no `WHERE`, `LIMIT`, join or
grouping) also carries, from `s`: when the text comes straight from a column that has an
embedding index there, made by the embedder `t` pins, its vectors are the ones `t` would be
given. This is how a table moves to another workspace, or to Iceberg, without its texts being
embedded again (2026-12-31). A copy that keeps some of the rows embeds them, because the map
is read in full before the first row is written.

`CREATE TABLE t AS SELECT ... FROM s` that copies the whole of `s`, in any order, gives `t` the
same embedding index: the same column name, pinned to the embedder `s` pins, declared in the one
commit that makes the table, with the vectors carried as above (2027-01-01). Without it the copy
had the text and no index, and indexing it again meant embedding every row. Where the text of an
indexed column is copied and the index cannot be (some of the rows, a column of the index's name
in the `SELECT`, an embedder this process has not loaded), the table is made without one and the
statement says so. A materialized view does not take its source's index. `CREATE OR REPLACE` over
a table that has an index keeps that index, and takes the vectors of the table it copies.

`current_facts` changes a handful of rows per refresh, so a refresh embeds a handful of texts, not
987.

### 5.3 Where a write can run

The process that writes needs MiniLM installed with the declared identity. **If it is not
installed, the write fails** with an actionable error. It does not write NULL vectors silently, and
it does not fall back to static-hash, which would mix identities within a table.

Only a write that brings **new text** needs the model. A rewrite of existing rows (compaction, a
type repair, a restore) carries every vector forward and embeds nothing (§5.2).

Who writes catalog tables today (code survey of the sibling repos, 2026-12-04):

| writer | writes | new text? |
|--------|--------|-----------|
| worker (`worker.opteryx`) | SQL `INSERT`, CTAS, `OPTIMIZE`, materialized-view refresh (trigger jobs, `app/worker.py`). tarchia's facts `INSERT` arrives here through the jobs API | yes |
| upload (`upload.opteryx`, Cloud Run) | uploaded files → parquet → `add_files`. tarchia's anchors/links arrive here | yes |
| xb500 (`xb500.opteryx`, Cloud Scheduler jobs) | log transforms; rewrites of mistyped columns; restore and backfill scripts | log transforms yes, rewrites no |
| `opteryx-iceberg` `add_files` | used by scripts (e.g. xb500's restore) | depends on the caller |

Not table writers: `jobs.opteryx` (result downloads), `opteryx-box` (result parts), `hadro` (query
output). Laptops do not write data files: tarchia goes through the jobs API (→ worker) and upload.

This needs a decision (D-4). Either:

- (a) every writer that brings new text has MiniLM: worker, upload and xb500. Upload is on Cloud
  Run, so it takes the same cold-start and image cost that keeps the model out of OData, or
- (b) only tables written by the worker declare an embedding column: materialized views and
  SQL-written tables. Documents uploaded for RAG land in a base table, and a materialized view over
  it declares the column; its refresh on the worker embeds. Upload and xb500 never embed: a write by
  them that would need to embed fails loudly, and a rewrite by them carries vectors forward.
  **Lean: (b).** The model lives only on the worker, which is already long-lived and paid for.

---

## 6. Read path

### 6.1 The prompt (D-10)

The process that plans the query embeds the literal, with the embedder installed in it. There is
no worker endpoint and no vector literal: OData installs MiniLM in its image (the worker's
onnxruntime + pinned `model.onnx`/`vocab.txt` stage), so `$search` stays one in-process query. A
process whose installed embedder is not the table's `embedding_identity` fails with an error naming
both (§6.3); there is no static-hash fallback.

`$search` requires an embedding index and searches the text column the index describes;
`search_column` is not consulted. `MATCH` on a column with no embedding index is refused.

### 6.2 The plan

OData plans `$search` as `COSINE_DISTANCE(body, '<prompt>')` (rank) and
`MATCH (body) AGAINST ('<prompt>')` (filter). The change is in the engine's binder
(`_bind_embedding_index`, `opteryx/planner/binder/binder.py`):

- Binding the table records each embedding index against the identity of the column it
  describes (`BindingContext.embedding_indexes`).
- `MATCH`, `COSINE_SIMILARITY` and `COSINE_DISTANCE` whose first argument is an indexed column
  bind with the index column in its place. The `*_INDEX` overloads (`vector`, `string`) take it,
  and their kernels (`draken_cosine_similarity_index`, `draken_cosine_distance_index`,
  `draken__match_against_index`) read the stored vectors and embed only the prompt. The scan
  reads the index column instead of the text.
- No vector constant: the prompt stays a string, embedded where the plan is made (D-10).
- MATCH on a column with no index is refused and names `CREATE EMBEDDING INDEX`. COSINE over an
  unindexed text column still embeds both sides.
- `SELECT *` leaves the index column out; naming it selects it.
- Anything that reads the index must sit before a projection that drops it: no projection
  carries it. OData ranks, pages and MATCHes before `$select` projects.
- AND/OR evaluate MATCH lazily on a narrowed selection view of the index column, as they do
  for ARRAY.

### 6.3 Mismatches are errors, and an unembedded file is a warning

| situation                                                   | result                          |
|-------------------------------------------------------------|---------------------------------|
| the installed embedder's identity ≠ the index's `embedding_identity` | error at bind, names both identities |
| a file in a scan that searches the index has no index column (written before the index) | warning (query message): not all rows have the index, results may be incomplete; no file named. Its rows read NULL |
| a row's vector is NULL (source text NULL/empty)             | similarity NULL ⇒ does not match, ranks last |

The second row was an error at first (answering from some files and not others is a partial answer),
and is now a warning, so a search over a half-embedded table still answers. The query says that not all
rows have the index and that results may be incomplete, with the count of affected files but not their
paths. The cure is a rewrite, which a refresh of a view does anyway. A scan that only selects the
index column by name reads such a file's rows as NULL, quietly.

### 6.4 Expected cost

Not measured; these are estimates to be checked against the purpose (§10). For `current_facts`:
reading 0.76 MB of vectors (one ranged GET; already-open file) plus ~0.4M multiply-adds. The request
should then sit near the 0.25 s floor plus the endpoint hop. The current figure is 0.86 s, and
~0.57 s once the rewrite is deployed.

---

## 7. Chunking (v1: none)

MiniLM reads at most 256 tokens; the identity records it (`minilm-l6-v2:256:…`). `current_facts`
bodies are a median 2.4 KB and up to 92 KB, so most are truncated: one vector sees only the start
of a body. A single `FINITE_VECTOR` per row cannot hold a variable number of chunk vectors.

- **v1 (this design):** one vector per row over the first 256 tokens. Simple, and testable against
  the purpose now.
- **Later, if recall is poor:** a chunk view. A materialized view with one row per chunk
  (`id, chunk_no, text`) declares the embedding column. Search ranks chunks and returns their
  parent ids. That needs a chunking function and nothing new in storage. A list of vectors per row
  would need a nested type the spec does not define.

Which to do is D-6, decided by measuring recall, not by preference.

---

## 8. Work, by component

**rugo (Parquet).** Standalone value: this also fixes the `VECTOR_FP16` → `LIST<DOUBLE>` downgrade.
- **Reader:**
  - Parse LogicalType union member 20 (`FiniteVectorType.num_elements`). Today it prints
    "Skipping unknown logical type id 20" and falls back to LIST.
  - `FINITE_VECTOR(n)` of `FLOAT16` reads as `VECTOR_FP16` with dimension n.
  - Other element types read as the ARRAY they are, since draken has no other vector tag.
- **Reader fast path:** because each vector is fixed-size, the values of non-null rows are one
  contiguous run of n × 2 bytes each. The definition levels are needed only to find null rows, not
  per element. The spec lets readers rely on the contract without checking it. The general
  path is kept as the uniform fallback.
- **Writer:**
  - `VECTOR_FP16` is written as `FINITE_VECTOR(dimension)` over `FIXED_LEN_BYTE_ARRAY(2)`
    `FLOAT16` with required elements, plus ConvertedType LIST.
  - The writer enforces finiteness.
  - This replaces the deliberate `LIST<DOUBLE>` branch in `rugo/src/parquet/parquet_writer.pxi`
    (~1379), which is a ruled behaviour being changed (D-7).

**Opteryx engine.**
- The `embedding_column` property, a VECTOR column allowed in a table schema, and table-level
  invisible columns (out of `*`, nameable).
- The write-path fill and carry-forward (§5.2), in native code: hashing, map lookup, column build.
  The embedder call already crosses into native code through the capability.
- Binder substitution and identity checks (§6.2, §6.3). The prompt stays a string (D-10).

**Worker (`worker.opteryx`).**
- MiniLM in the image, for the write-path fill.

**OData (`odata.opteryx`).**
- MiniLM in the image, installed at startup: OData plans `$search`, so it embeds the prompt
  (D-10). No endpoint.
- `$search` reads the `embedding_column` property and is refused without an index.

**tarchia.**
- `match_threshold` 0.2 was tuned for static-hash similarity. MiniLM scores differ, so it has to be
  re-tuned.

---

## 9. Not in this design

- ANN / IVF / HNSW, `nprobe`, and a vector cost model (brute force at these sizes, §2).
- Binary or int8 codes. They are worth having only if the fp16 read turns out to be the cost; that
  is a measurement, not a plan. `FINITE_VECTOR` of BOOLEAN (bit-packed, 48 bytes per vector) is the
  spec-shaped form if it is ever needed.
- Supplying your own vectors (`INSERT` into the embedding column, or a column of embeddings made
  elsewhere). Only system-filled vectors are designed here.
- The shelved programme's code (`VectorSearchStrategy`, `.vidx`, `CREATE/REFRESH INDEX`,
  `vector_search_cost.py`). It is deleted on its own (D-8), not as part of this work.

---

## 10. Measured against the purpose

The purpose is RAG retrieval that stays fast as tables grow. Done means:

1. **Latency:** tarchia's recall request in production, the same ABBA harness as §1, against the
   post-rewrite baseline: the target is near the no-`$search` floor (~0.25 s + the endpoint hop).
2. **Growth:** the same request against a 10k-row and a 100k-row copy. Time should grow with bytes
   read, not with an embedding pass.
3. **Write:** the refresh time of `current_facts` before and after, with a handful of changed rows.
4. **Quality:** MiniLM vs static-hash recall on tarchia. There is no labelled set today; building a
   small one (prompt → expected fact ids) is part of the work.

---

## 11. Decisions for the architect

| #   | Decision | Lean |
|-----|----------|------|
| D-1 | Vectors live in data files as an invisible column: out of `SELECT *`, selectable by name (reverses shelved rev 2 and shelved D-1) | RULED 2026-12-04 |
| D-2 | Column name `<source>_embedding`; no stored hash column | RULED 2026-12-04: approved |
| D-3 | Element type `FLOAT16` (= `VECTOR_FP16`, half size) vs `FLOAT` (wider reader support) | RULED 2026-12-04: FLOAT16 |
| D-4 | Who writes vectors: (a) worker, upload and xb500 all have MiniLM, (b) only worker-written tables declare the column (§5.3) | RULED 2026-12-04: (a), all writers embed |
| D-5 | Prompt embedded by a worker endpoint, failing hard if the worker is unreachable | SUPERSEDED 2026-12-05 by D-10 |
| D-6 | v1 without chunking, then a chunk view if measured recall needs it | Yes |
| D-7 | rugo reads and writes `FINITE_VECTOR`; `VECTOR_FP16` is written as `FINITE_VECTOR`, replacing the `LIST<DOUBLE>` downgrade | RULED 2026-12-04: reads and writes |
| D-8 | Delete the shelved index programme's code | RULED 2026-12-04: delete it now; it was an experiment and it failed. Not gated on this design landing |
| D-9 | Declared with `CREATE EMBEDDING INDEX <name> ON t (<text>)` / `DROP [EMBEDDING] INDEX <name> ON t`, the column takes the index name, `SHOW CREATE` emits it, and the `embedding_column` TBLPROPERTIES route is removed with no alias | RULED 2026-12-05 |
| D-10 | The process that plans the query embeds the literal with its installed embedder (no worker endpoint, no vector literal): OData installs MiniLM in its image. `$search` requires an embedding index and finds its column through it (not `search_column`); `MATCH` without an embedding index is refused | RULED 2026-12-05 |

Stages, each usable on its own:

1. rugo `FINITE_VECTOR` read and write (D-3, D-7).
2. Embedding column, write-time fill and carry-forward (D-1, D-2, D-4).
3. Worker endpoint, OData prompt vector, binder substitution (D-5), measured per §10.
4. Chunking, only if §10.4 says so (D-6).
