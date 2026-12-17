# Native result write: `query_to_parquet()` for worker results and the odata read

Status: DESIGN RULED (R1-R11). Built: rugo's C++ column conversion with row ranges (§2.6, `_column_input_build.hpp`, `write_row_group_ranges`) and the engine's parquet result writer, `Session.query_to_parquet()` (§2.1-§2.2, `src/cpp/engine/native_parquet_chunk_sink.hpp`). And the read side (§2.4: `$row_id` behind the session flag `row_id=True`, and `RowIdPagingStrategy`). And the R9 switch (2026-12-16, below). The §2.5 sizing sweep is not run (ruled 2026-12-16: ship the defaults). Revised 2026-12-16 after the architect's direction (§0, §4). Everything in this document comes from reading the code. Nothing was benchmarked.

## 0. Purpose and rulings so far

**Purpose:** make worker.opteryx finish a query sooner, and make odata read that query's results faster. Results are the files under `gs://{results}/{job_id}/`, laid out in `opteryx_shared_services/job_results.py`.

**Shape (architect, 2026-12-15):** a `query_to_parquet()` that yields memoryviews. All the work except the write IO runs natively: executing the query, batching rows, encoding parquet, computing statistics and building the manifest. Python only forwards bytes to storage.

**Rulings (2026-12-16):**
- **R1.** The jobs and odata read API may change. The stored row-number column is not a contract.
- **R2.** Writer topology: use whichever writer is fastest.
- **R3.** Result file sizing was set about 12 months ago and probably no longer holds. Re-derive it.
- **R4.** The manifest format is free. Use whatever is best.

---

## 1. Today

### 1.1 Worker: from the engine to GCS

`worker.py` ~1475-1600. Every step below runs on the Python thread, and most of them run after the engine has produced its last row:

| # | Step | Cost |
|---|---|---|
| 1 | `execute_to_morsels(max_size=50_000)`, then `_capped` | the cap is below the engine's 65,536-row scan morsel, so **every** morsel is sliced (and every 131,072-row sink chunk becomes 3 pieces); `Morsel.slice` copies strings |
| 2 | `_compact`: `morsel.take(range(n))` once the size estimate passes 256 MB | copies every row |
| 3 | `Morsel.combine` per part | copies every row |
| 4 | `_with_row_numbers`: `vector_from_sequence` + `morsel.copy()` + append | builds a column, copies the morsel |
| 5 | `rugo_parquet.write_parquet_fast(part)` | encodes in one call; holds ~256 MB of rows plus their bytes |
| 6 | `blob.upload_from_string(data)` | synchronous; while it runs nothing drains the queue (depth 4), so the engine stalls |
| 7 | `build_parquet_manifest_entry_from_morsel` (opteryx_catalog) | re-derives the file's statistics in Python |
| 8 | `encode_parquet_manifest` → `manifest.parquet`; then `catalog.json` | once per job |

The rows are copied three or four times between the engine and GCS. Encoding and upload are serial with each other and with execution.

### 1.2 Odata: reading results

`odata.opteryx/app/routes/v4/jobs.py` `_result_order` runs every read as a query over the result's files (`JobResultDataset`). With no `$orderby`, it **orders by the row-number column** so that `$skip` and `$top` page stably. With an `$orderby`, it appends the row number as a tie-break. The docstring gives the reason: the engine reads files and row groups in parallel, so rows arrive in no fixed order. As a result, **every page read sorts the entire result.** That is a full scan plus a full sort to return one page.

### 1.3 Native pieces that already exist

| Piece | Where |
|---|---|
| Streaming parquet encoder that yields bytes (`add_row_group` → `take_pending` / `finish`) | `rugo/src/parquet/_parquet_writer.hpp` `StreamingParquetWriter` |
| Encoding pool | `rugo/src/_writer_pool.hpp` |
| Per-file statistics | `src/cpp/planner/file_stats.hpp` `FileStatsAccumulator` |
| Manifest rows, and **encoding them as the manifest parquet's columns** (the catalog format, the one `JobResultDataset` reads) | `planner/native_manifest.hpp`, `planner/manifest_encode.hpp` |
| Row position for free: `$file` (index into the bound file list) and `$ordinal` (file-local, exact under deletes and pruning) | `opteryx/constants/row_identity.py`, `NativeParquetScanSource` |
| Engine sink interface, and the "per-row work in C++, cross into Python once" precedent | `executor.hpp`, `native_merge_sink.hpp` |

What does **not** exist natively: the conversion from DrakenVector to the writer's `ColumnInput` (today it is `_encode` in `parquet_writer.pxi`, about 1,160 lines of Cython that use Python objects), and a batcher (`MorselBatcher` is Cython holding a Python list).

---

## 2. Proposal

### 2.1 What it looks like from Python

```python
for event in session.query_to_parquet(sql, path_template, params=..., visibility_filters=..., **sizes):
    match event:
        FileStart(file_id, path)        → open a resumable upload at path
        Chunk(file_id, memoryview)      → upload.write(view)        # the only per-item work
        FileEnd(file_id, path, rows, bytes, row_groups, uncompressed_bytes)
                                        → upload.close()
        Done(manifest: memoryview, files: [FileEnd, ...], schema, rows, telemetry)
                                        → upload manifest.parquet, write catalog.json
```

- **The engine names the files from a path template (R11)**, e.g. `"gs://{results}/{job_id}/data/part-{file_id:04d}.parquet"` — `job_results.data_path`'s layout with `{file_id}` (optionally zero-padded) left open. The manifest the engine encodes lists those paths. The engine still does no IO: there is no native GCS code or credentials question.
- **Built (2026-12-16):** `opteryx/models/result_write.py` holds the spec and the events; `Done.files` is in the manifest's order (close order, R8), since FileEnds of different workers arrive interleaved. A statement that is not a native data pipeline (EXPLAIN, SHOW, SET, INSERT, DDL) and a batch of statements are refused.
- **Ruled 2026-12-17: `query_to_parquet` takes every statement kind.** The refusal above broke every non-SELECT job once the worker moved to `query_to_parquet` (worker c5b5572; dbt sends SET, SHOW and DDL), and the fleet was rolled back. Now: EXPLAIN, SHOW and a statistics-only answer have their rows built when they run, so they are a plan constant by the time they are written; they cross into a native buffer once and the same parquet sink writes them (`compiler.compile_materialized_to_native`, the `_compile_materialized_source` pattern), at DOP 1 to keep their order. A receipt (SET, DDL, INSERT, MERGE, OPTIMIZE) writes no file: Done carries a manifest of no files, `schema` `[]` and `rows` = the receipt's `record_count`, and the message joins the telemetry. A batch writes its last statement's result; the statements before it run as `execute()` runs them. The engine's `set_parquet_sink` now accepts a zero-column final schema (`final_schema_set`).
- **Chunks have a fixed size** (e.g. 16 MiB) and only the last chunk of a file is short. GCS resumable uploads accept only multiples of 256 KiB except for the final chunk, so the worker forwards each view unchanged with no buffering in Python. The native side cuts rugo's variable-sized blocks into chunks; that is a few lines of `vector<uint8_t>` bookkeeping.
- **Each memoryview has its own owner.** A small native object holds the buffer and exposes it through the buffer protocol, so there is no copy and the view stays valid until Python drops it. This object is the only new Cython.
- **Backpressure comes from a bounded queue.** If uploads are slow, the engine slows down, and memory held is capped at the chunks in flight. Uploads now **overlap execution**, where today they run after it.
- **Errors:** an engine error ends the stream with an exception, as `execute_to_morsels` does today. The worker aborts the open uploads, and objects that never finished never exist. Files that were already closed are deleted by the worker, which holds the list.

### 2.2 The engine side

A terminal sink, `ParquetChunkSink : Sink`, chosen at the Exit by `compile_to_native` in place of `set_queue_sink`.

- **Local state (per worker):** a native batcher, one open `StreamingParquetWriter`, its `FileStatsAccumulator`, and a chunker.
- `sink()`: rows → row groups → `add_row_group` → `take_pending` → fixed-size chunks → output queue.
- `combine()`: flush the tail and close the file, which emits the native file row.
- `finalize()`: order the file rows (§2.4), encode them with `manifest_encode` into `manifest.parquet` bytes, and emit `Done`.

The output queue carries `{kind, file_id, owned buffer}` items instead of `CxxMorsel`. `engine.hpp`'s invariant "the last sink is the QueueSink" (~1912, and the empty-result morsel at ~2278) becomes "the last sink is a terminal sink". For a zero-row result, `Done` carries the schema and the manifest lists no files.

**Built (2026-12-16):** `MorselQueue` became `HandoffQueue<T>`; the writer's queue is `ChunkQueue` (`src/cpp/chunk_event.hpp`), drained by `PyChunkQueue`, whose `ChunkBuffer` owns each chunk and exposes it through the buffer protocol. The driver finishes whichever queue the plan's terminal sink uses (`native_plan_execute_chunks`). The manifest is encoded natively (`encode_manifest` → rugo's writer with `write_parquet`'s defaults) and is byte-identical to `NativeManifest.to_parquet()` of the same rows; `_operators` now compiles with the same `RUGO_PARQUET_CREATED_BY` as `rugo_native` so the footers agree. Statistics are `FileStatsAccumulator`'s, fed once per row range (a range that is part of a morsel is sliced for it). Known limits, each a code comment: a file rolls on bytes the writer has released, which lag by up to one block (4 row groups); the statistics pass spawns its own threads per worker. `_operators` carries its own copy of rugo's writer pool.

### 2.3 Writer topology (R2: fastest)

- **Unordered results:** one writer per engine worker, each rolling its own files. Encoding runs in parallel across workers, plus rugo's pool inside each. SQL gives no order here, so any file order is a correct answer, and it is stable once written because the files are immutable.
- **ORDER BY:** the terminal pipeline is already pinned to dop 1 (`_order_pins`), so there is one writer. Rows land in sort order across files in sequence. Parallelism comes from rugo's per-column pool. A writer that claims SortSink chunk ranges is the follow-up if this measures as the bottleneck (§5). It is not proposed now.
- **Small results:** a result smaller than one row group per worker would produce one tiny file per worker. Proposed: if a worker's file would close with fewer than N rows, give its rows to a shared "tail" writer instead of opening its own file. This is a performance default with a measurement, not a ruling.

### 2.4 Row position replaces the row-number column (R1)

The stored `__opteryx_row_number` column is dropped. The job's order becomes positional: **manifest row order × file-local row order**.

- For ORDER BY, the manifest lists the single writer's files in sequence. For unordered results, the order is the order in which files closed. Either way the manifest's order is the result's order, and each file's `record_count` gives its starting offset as a running sum.
- **Paging with no `$orderby`, `$filter` or `$apply`:** read the row range `[skip, skip+top)` directly. Pick the files from the running `record_count`s, the row groups from each footer's counts, and slice the edges. There is **no sort and no full scan**. A page read costs about one or two row groups.
- **`$orderby` with a tie-break:** use the scan's existing row-identity columns, `($file, $ordinal)`, as the tie-break instead of a stored column. These are exact and cost nothing to store. One condition: `$file` must index the manifest in the order it was written. `row_identity_files` is the bound file list before pruning, so this holds if `JobResultDataset` keeps the manifest's order.
- **`$filter` / `$apply`:** no change. These are queries over the result.

This adds work on the read side, and those decisions are listed in §4.

**Built (2026-12-16), as one virtual column instead of the pair.** The architect ruled `$row_id`: a row's position in the stored order, the running sum of the manifest's physical `record_count`s before its file plus its `$ordinal` (constants/row_identity.py).
- **The flag (R7):** `opteryx.session(row_id=True)`. On such a session every manifest-backed Scan offers `$row_id`, invisible to `*`; without it the name does not resolve. odata sets it for job reads, and `_result_order` names `$row_id` where it named the stored column.
- **The scan:** the native parquet scan appends it like `$file`/`$ordinal` (identity kind 2, the file's base passed with its index). A predicate on a row address is no longer offered to the scan, so it stays a Filter above it.
- **Paging:** `RowIdPagingStrategy` (before operator fusion) matches `Limit → Order($row_id ASC first) → Project* → Scan` with no scan predicate, no pushed limit and no deletes. It narrows the manifest to the files holding `[k, k+n)`, gives the scan that range (a `RowRangeAdmission`, the row-admission hook deletes use, so row groups outside are never submitted and the edges are masked) and drops the OFFSET. Tests: `tests/storage/test_row_id_paging.py` (a 4-file result written by `query_to_parquet`, pages read 0-2 of 64 row groups).

### 2.5 Sizing (R3: re-derive)

**Ruled 2026-12-16: ship these defaults; no local sweep.** The measurements that set them are production quantities: upload throughput on the n4a fleet, worker completion and odata latency. Laptop timings stand in for them poorly. The knobs are re-read from production telemetry after deploy (`worker_timings.write_results_in_stream`, odata page latency). Each default is paired with the measurement that should move it:

| Knob | Default | Set it by |
|---|---|---|
| Rows per row group | 65,536 (rugo's measured best for reads) | odata page latency for `$top` 100 / 1,000 / 10,000 (a page should touch one row group) |
| Byte cap per row group | 64 MiB of projected arena bytes | peak RSS on a wide-string result |
| File roll | 256 MiB **encoded** bytes (today the threshold is 256 MB of *in-memory estimate*, which `_compact` exists to correct) | worker completion time against file count, and odata scan planning time against file count |
| Chunk size | 16 MiB | upload throughput on the n4a node |
| Encoding profile | today's `write_parquet_fast` (no in-file statistics, dictionary, bloom filters or page index; pruning comes from the manifest) | as now; re-check whether a dictionary pays for itself on the odata read |

### 2.6 Batching without copies

**Built (2026-12-16):** `build_column_inputs` (`rugo/src/parquet/_column_input_build.hpp`) builds a row group's `ColumnInput`s from **row ranges across one or more held morsels**; a whole morsel is one range. Strings are `StrSlice`s into the source arena and are never copied (verified). A dictionary-shaped column keeps its dictionary only when the row group is one range; across ranges each morsel has its own dictionary, so values are gathered and the writer builds the row group's. With it:
- there is no `slice` for 131,072-row sink chunks and no `combine` for small morsels;
- no new arena is built, so draken's uint32 arena-offset ceiling (the 1 GiB `MORSEL_MAX_ARENA_BYTES`) does not apply here, and only the row-group byte cap in §2.5 remains;
- the morsels being referenced are held (`shared_ptr<CxxMorsel>`) until `add_row_group` returns.

This C++ conversion also closes a separate gap: rugo's writer currently cannot run without Python, which CLAUDE.md requires.

### 2.7 Manifest (R4)

Proposed: keep the **catalog manifest parquet format** that `JobResultDataset` already reads, and produce it natively with `manifest_encode.hpp` from the sink's file rows. Reasons:
- the native rows and the encoder already exist, so nothing has to be written;
- odata plans over result files exactly as it plans over a dataset, including manifest pruning;
- `opteryx_catalog`'s Python (`build_parquet_manifest_entry_from_morsel`, `encode_parquet_manifest`) leaves the worker path entirely.

Something cheaper, such as a binary sidecar, would only beat this if manifest reads show up in odata latency, and nothing so far suggests they do. `catalog.json` (schema and snapshot record) stays as a once-per-job write by the worker.

---

## 3. What changes where

| Repo | Change |
|---|---|
| opteryx-core | the `ParquetChunkSink`, chunk queue and owned-buffer object; `query_to_parquet()` on the session; the terminal-sink invariant; positional-range reads for paging (§2.4) |
| rugo | a C++ DrakenVector → `ColumnInput` range conversion, with `_encode` becoming a thin Cython shell over it |
| worker.opteryx | replace the loop at ~1475-1600 (steps 1-8) with the event loop in §2.1; drop `_compact`, `_with_row_numbers`, the manifest-entry building, `SIZE_THRESHOLD_BYTES` |
| odata.opteryx | replace `_result_order` with a positional page read and the `($file, $ordinal)` tie-break |
| opteryx-shared-services | `job_results` layout stays the same: still `part-NNNN.parquet` + `manifest.parquet` + `catalog.json` |

Rollout (R9): one breaking switch. The worker, odata (`_result_order` replaced, its legacy branch deleted) and the jobs API change together. Results written in the old layout are not read after the switch.

Built (2026-12-16), uncommitted in each repository:
- **worker.opteryx:** `process_statement` drives `query_to_parquet` and forwards each chunk to its file's resumable GCS upload (`blob.open("wb", chunk_size=16 MiB)`: 256 KiB multiples). If the statement fails, the files already finished are deleted. `manifest.parquet` is the engine's `Done.manifest`. `manifest.json` lists `Done.files` in manifest order, with `approx_size` set to each file's `uncompressed_bytes` (added to FileEnd for this). Its `columns` are `str(ColumnType)`. Deleted: the row numbers, compaction, part buffering, `_write_parquet_table`, the manifest entries built from morsels, and `_copy_part_without_column`; SAVE RESULTS now copies parts as they are. `worker_timings` loses `write_results_after_stream`, `manifest_entries` and `row_numbers`. The release check runs every statement through `query_to_parquet` and reads its files back.
- **odata.opteryx:** the job route builds its session with `row_id=True` and orders by `$row_id`: alone with no `$orderby`, last as a tie-break otherwise, and not at all with `$apply`. `hidden_columns`/`_without_hidden` are deleted. A `$skip` page reads only the files and row groups that hold it: measured as range [150000, 150101) over one file.
- **jobs.opteryx:** `_without_column` is deleted from `/download`.
- **Clients:** the IDE (web.opteryx and opteryx-box), the box adapter and opteryx-sqlalchemy page with `$skip`; the `__opteryx_row_number ge N` filter is gone.
- **Deploy:** worker, odata, jobs and web together (and opteryx-box if it runs against the same services), then release opteryx-sqlalchemy. Results written before the deploy keep the row-number column and show it as an ordinary column; ruled 2026-12-17: accepted, they age out.
- **Releases needed:** opteryx-core 0.10.20 (`query_to_parquet`, `row_id` and FileEnd's `uncompressed_bytes`; the worker and odata already pin it, jobs needs nothing new), then opteryx-sqlalchemy. The worker's engine contract and release check cannot pass before 0.10.20 is out.

Later reuse, not in this scope: INSERT, CTAS, MERGE and OPTIMIZE could use the same sink and remove `serial_engine.py`'s `_push_impl` loops. Their catalog writer handles would then take raw bytes instead of opening rugo themselves.

---

## 4. Rulings (2026-12-16, second round)

- **R5.** `Done` also carries the per-file rows (path id, rows, encoded bytes, row groups), so the worker writes its Firestore summary without decoding the manifest.
- **R6.** "Ordered" is **implied for job results**. It is not a field in `catalog.json` and not a general relation property. `JobResultDataset` reads are positional by definition.
- **R7.** odata's `($file, $ordinal)` tie-break is exposed through a **planner flag** that odata's session sets. `$file`/`$ordinal` stay out of the user-visible SQL surface.
- **R8.** For results with no ORDER BY, the order files closed **is** the job's order. Two runs of one job may differ; each stored result is stable.
- **R9.** **Breaking change is acceptable.** No dual-layout reader: the worker, odata and the jobs API switch together. Results stored with `__opteryx_row_number` are not supported after the switch. `_result_order`'s legacy branch is deleted rather than kept.
- **R10.** `query_to_parquet()` is **parquet only**. Other formats are not designed for now.

- **R11.** (Asked while building: Python naming files at `FileStart` contradicted the engine encoding the manifest, which lists paths.) `query_to_parquet` takes a **path template**; the engine names every file and encodes `manifest.parquet` itself.

No design decisions are open. What remains is implementation sequencing and the measurements below.

Baseline: the production service's own telemetry (`worker_timings`, odata request latency). No local baseline run is needed. The §2.5 sizing comes from that same telemetry after deploy; no local sweep (ruled 2026-12-16).

## 5. Not proposed

- Native GCS upload. IO stays in Python by design (§0).
- Parallel writers for ORDER BY. Only if the single writer under the existing pin measures as the bottleneck.
- Changing `execute_to_morsels`. Its 65,536 cap still slices the 131,072-row sink chunks for callers that want morsels. That is a separate change.
- An interim fix in the worker (raising `max_size`, which removes step 1). It is a one-line change in worker.opteryx, independent of this proposal.
