# ADD COLUMN on catalog datasets: a schema update, not a rewrite

Status: IMPLEMENTED for the ruled parts (2026-12-07). A non-null DEFAULT is still open
and keeps today's rewrite.

Implemented:
- catalog `SimpleDataset.alter_columns`: ADD with no donor (and nothing else) goes to
  `OpteryxCatalog.add_dataset_columns`, which publishes with no file write.
- catalog `_publish_schema_only` is shared with `declare_embedding_column`. It retries a lost
  pointer race on the new head, and refuses (does not retry) when the schema moved.
- F0: `_evolve_schema(publish=False)` advances `next-field-id` at once.
- catalog `_rebase_onto_current`: `schema` is in `REBASE_SAFE_OPERATIONS`. A moved schema
  is rebased over only when `_schema_only_adds_columns(old, new)`.
- core `OpteryxConnector.add_column` sends a donor only for a non-null DEFAULT.
- core `compiler._null_fill_type`: TIME fills as INT64 + LogicalKind.TIME in the declared
  unit (what `_time_coerce` makes present files emit).
- tests: `opteryx-catalog/tests/test_add_dataset_columns.py`, rebase cases in
  `tests/test_add_files_rebase.py`, and
  `opteryx-core/tests/integration/test_add_column_metadata_only_local.py`.

Rulings (architect, 2026-12-07):
- (a) DEFAULT non-null: OPEN, the architect is considering it.
- (b)/(c) ADD only goes metadata-only. DROP, retype and RENAME keep the rewrite. The
  docstring's posture is rewritten.
- (d) Allow the add-only rebase: appends rebase over a `schema` commit whose schema is a
  pure superset (by schema-doc comparison), and ALTER retries over appends.
- (e) Fix the scan null-fill: `_null_fill_type` types TIME (and resolvable ARRAY) from the
  declared schema rather than refusing.
- F0 is fixed in this work.
Origin: `docs/REALTIME_INGESTION_OPTIONS.md` §3.4. Streamed log tables commit every
5 minutes, and an ADD COLUMN that rewrites every file loses that race.

## 1. What the read path does today with a file that lacks a column

Established by reading the code. No tests were run.

| Stage | Behaviour for a file without field id F of the current schema | Verdict |
|---|---|---|
| Binding | `OpteryxConnector` binds `table.schema(snapshot.schema_id)`, the schema of the RESOLVED snapshot, not `current-schema-id` (`opteryx_connector.py:397,925`) | time travel already correct |
| Footer gate / native scan | Ruled and built 2026-10-05 (`schema_evolution_absent_column_null_fill_2026_10_05`): the gate records `absent[path]` and `NativeParquetScanSource` emits an all-NULL constant typed from the bound schema. A file lacking every read column does no IO. | correct, **except** TIME32/TIME64 and ARRAY without a resolved element chain: the scan is REFUSED with the column named (`compiler._null_fill_type`) |
| Column matching in the parquet scan | By NAME, not field id (`data_files_match_field_ids` covers the Avro reader only) | sound today, because DROP/RENAME/retype rewrite the files, so no current file holds a name the schema doesn't declare (see 3c) |
| Manifest decode | `positions_of` (`manifest_decode.hpp:164`) keys each stat by the row's own `field_ids`. A schema field id absent from the row's list leaves the cell at its defaults: `null_count = kUnknown`, no bounds, no sum | unknown, never wrong |
| Pruning | `prune_files` keeps any file where a term cannot be decided, so an unknown cell keeps the file | correct. Old files are never pruned on the new column, even for `x = 5`, which they cannot match (a missed prune, not a wrong one) |
| COUNT(x), SUM/AVG(x) from stats | `total_null_count` / `total_sum` return unknown if ANY file is unknown, so the strategy declines and the scan runs | correct, slow |
| MIN/MAX(x) from stats | `extreme_ends` (`manifest_estimates.hpp:558`) SKIPS files with no bound and folds the rest | correct for an absent column (its files hold only NULLs). **But see finding F1.** |
| Compaction | Runs as a query plan through the native scan, so it reads the NULL fill and writes files that carry the column | correct |

Precedent: `declare_embedding_column` already adds a column without touching any file.
It writes the schema doc (`_evolve_schema(publish=False)`), then `commit_schema_only`
makes a snapshot over the SAME `manifest_list` with operation `schema`.

## 2. Design

`alter_columns(add=[...])` with no drop/retype goes the embedding path:

1. `_evolve_schema(..., publish=False)`. This writes the new schema doc. The new column gets `next-field-id`.
2. `commit_schema_only(sid, ...)`. This makes a snapshot with the parent's `manifest_list`,
   `schema_id = sid` and operation `schema`. It is ONE conditional Firestore transaction
   (CAS on `current-snapshot-id`). There is no data file, no manifest, and no window
   where the schema is new and the files are old: the pointer and the schema move together.
3. If the dataset has no snapshot yet, the pointer moves by a plain update (as the
   embedding path does).

Properties that follow:
- **Time travel:** each older snapshot keeps its own `schema-id` and binds without the column.
  Schema docs are never deleted (`catalog_never_deletes_old_schema_documents`).
- **Stats and pruning:** pre-ALTER manifest rows carry no entry for the new id, so their
  cells stay unknown. They cannot prune wrongly or give a wrong COUNT or SUM. Files
  appended after the ALTER carry real stats.
- **The race:** see 3d. The ALTER becomes milliseconds of work, not minutes.
- **No maintenance lease** is needed: nothing is rewritten. A compaction that loaded
  the dataset before the ALTER loses its CAS rather than reverting the schema.
- DROP and retype keep the rewrite (3c). RENAME also rewrites today (3c).

## 3. Decisions for the architect

**(a) `ADD COLUMN x T DEFAULT <non-null>`.** The standing ruling says DEFAULT is the value
written into existing files, and with no rewrite there is nothing to write it into.
- (a1) Refuse a non-null DEFAULT on catalog datasets, at plan time, with a message
  that names the reason. ← recommended: smallest change, honest, keeps the ruling.
- (a2) Keep the rewrite path for that case only (two code paths, and the slow one
  stays reachable on streamed tables).
- (a3) Store a read-time default in the schema (Iceberg `initial-default`). This reverses the
  2026-08-13 ruling. It needs the scan to fill a literal, not NULL, and stats to know
  about it.

**(b) The `alter_columns` docstring says "reads need to know nothing about schema
generations".** That posture already ended on 2026-10-05 (the null-fill ruling) and with
`declare_embedding_column`. This change makes it official for ADD. The docstring gets rewritten
to say: files may lack columns the schema added; readers NULL-fill by name.

**(c) Scope.** ADD only. DROP and retype keep the rewrite. ⚠ Correction to the brief:
**RENAME is NOT metadata-only.** `alter_columns` passes `rename` to
`patch_columns` and rewrites every file. It has to: the parquet scan matches by NAME. A
metadata-only RENAME would need the parquet scan to match by field id, which is a separate design.

**(d) Making the concurrent-append race actually go away.** Two directions:
- ALTER loses to an append that lands between its load and its write. A schema-only
  commit carries no files, so re-reading the head and retrying is always sound.
  Proposal: retry up to `ADD_FILES_COMMIT_ATTEMPTS` (reload head, rebuild the snapshot). This is
  "rebase" in the sense the 2026-11-03 ruling uses.
- An append in flight across the ALTER (built under the old schema, committing after)
  hits `_rebase_onto_current`, which refuses when `current_schema_id` moved, and also
  refuses because `schema` is not in `REBASE_SAFE_OPERATIONS`. So **the streamed table's
  next commit FAILS** (3 attempts, then a raised `SnapshotRaceError`). Rebasing it is sound
  when every intervening schema change only ADDED columns: its manifest rows are keyed
  by field ids that ADD never renumbers, its files lack the new column (NULL-fill), and the
  rebased snapshot takes the new `schema_id` from the fresh metadata.
  Proposal: let `_rebase_onto_current` pass a `schema` commit whose schema is a pure superset
  of the one the append was built against. Decide that by comparing the two schema docs:
  every old column must be present with the same id, name and type. Comparing the docs
  means nothing has to trust a label. ← This amends the 2026-11-03 rebase ruling, so it is
  yours to make.
  If you rule no, the race shrinks from minutes to one round trip, but it does not go away.

**(e) TIME / unresolved-ARRAY columns.** A metadata-only ADD of a TIME column would make
every `SELECT` of it over an old file REFUSE (`_null_fill_type` returns None).
- (e1) Refuse ADD COLUMN of TIME32/TIME64 and of an element-unresolved ARRAY on catalog
  datasets, at plan time. ← recommended
- (e2) Keep the rewrite for those types.
- (e3) Teach `_null_fill_type` to type TIME from the declared schema. This is a scan change.

## 4. Findings while reading (not fixed; reported per §8)

- **F0 (bug, catalog): `next-field-id` is not advanced by a schema-only commit.**
  `_evolve_schema(publish=False)` returns the new counter but does not write it.
  `commit_schema_only` → `save_dataset_metadata` doesn't write `next-field-id` (it is in
  `_COMMIT_CARRIED_DATASET_KEYS`, carried from the stored doc). So after
  `CREATE EMBEDDING INDEX` on a dataset that has a snapshot, the stored counter still names
  the embedding column's id, and the next ADD COLUMN reuses it. Manifest stats are keyed
  by field id. The metadata-only ADD would go through the same path, so this fix is
  part of the work: the commit writes the counter and `_carry_unowned_keys` already takes
  the max.
- **F1 (latent, core): the statistics-only MIN/MAX answer skips files with no bound.**
  `extreme_ends` folds only bounded files and still returns "answered". That is right
  when the unbounded files hold only NULLs (an absent column, an all-NULL file). It is
  WRONG for a file whose bounds are unknown but which holds values (stats not
  collected, a type the manifest doesn't bound). `get_min_max_from_manifest` gates only
  on `stats_are_authoritative`. Not caused by this change, and safe for its case, but
  the "answer" invariant leans on it.

## 5. Tests (after rulings)

Catalog (`tests/test_alter_columns.py`): ADD writes no data file and the snapshot reuses
`manifest_list`. The snapshot's `schema_id` is the new one, and the previous snapshot keeps
the old one. `next-field-id` is advanced. A non-null DEFAULT is refused (if a1).
An append racing the ALTER rebases (if d).

Core: a catalog-backed dataset with pre-ALTER files. `SELECT x` returns NULLs. `WHERE x = 1`
returns 0 rows and `WHERE x IS NULL` returns all of them. `COUNT(x) = 0`, and `MIN(x)` / `MAX(x)` are NULL. After an
append carrying x, the aggregates match a full scan. Then `make q`, then `make slt`.
