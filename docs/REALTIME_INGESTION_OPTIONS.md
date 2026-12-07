# Near-real-time ingestion into catalog datasets — design options

Status: OPTIONS FOR THE ARCHITECT TO RULE ON. Design only. Nothing here is built
and nothing was measured for this document: every number below is quoted from
code, memory or the xb500 docs, and where it is quoted it says so.
Date: 2026-12-07.

The case that prompted it is the xb500 log SIEM (a dogfood: logs queried and
billed through Opteryx itself). The options are written for catalog datasets in
general; the SIEM is the worked example.

---

## 1. Where we are

### 1.1 The pipeline as built (read from `xb500.opteryx`, 2026-12-07)

```
Cloud Logging sink ──► Pub/Sub (one topic/subscription per stream, 7 d retention, 600 s ack)
                         │  xb500 drain every 5 min (DRAIN_SECONDS 120, ≤ 50k msgs)
                         ▼  dataset.append(morsel) → ONE parquet file + ONE commit, then ack
BRONZE  opteryx.raw_logs.{stdout,requests}   (entry verbatim, ingest_ms, source, line)
                         │  task fired by every bronze commit, bound :parent_version/:current_version
                         ▼  WHERE ingest_ms > :parent_version AND ingest_ms <= :current_version
SILVER  opteryx.ops.{stdout_log,request_log}  DISTINCT ON key + LEFT ANTI JOIN silver
                         │                     over event_timestamp >= NOW() - 1 h
                         │  7 tasks fired by every silver commit
                         ▼  WHERE ingest_ms > (SELECT COALESCE(MAX(ingest_ms),0) FROM target)
DERIVED audit_log, billing.events, catalog_changes, policy_changes, auth/upload/odata events
```

Facts this document leans on:

- **Volume is small.** `raw_logs.py`: a day of stdout is ~700 MB, ~2.5 MB per
  five minutes. This is not a throughput problem; it is a *frequency* problem.
- **Every commit is one file per table.** `Dataset.append` writes one parquet
  file and one snapshot (opteryx-catalog `dataset.py:1397`). Each drain therefore
  produces a file in bronze, then (via tasks) one in silver, then one in each
  derived table that received rows. ~288 commits/day per table.
- **Every commit rewrites the whole manifest.** `append` reads the parent's
  parquet manifest, appends one entry, and writes the *cumulative* list as a new
  `manifest-<snapshot_id>.parquet`. Commit cost is O(files in the table), and
  the bytes written over a day of commits are O(files²) until compaction resets N.
- **Commits are compare-and-set** on the dataset document (`_persist_metadata`,
  `SnapshotRaceError`). `add_files` rebases over appends/compactions/statistics
  commits (`REBASE_SAFE_OPERATIONS`, architect 2026-11-03); `append` as called by
  the drain does not rebase — a lost race fails the drain *before* its ack, so
  Pub/Sub redelivers and silver dedupes. Correct, at the cost of one drain.
- **Bronze has one writer**, and `_ingest_ms` depends on it: rows carry
  `max(now_ms, highest_snapshot + 1)`, which falls inside the commit's
  `(:parent_version, :current_version]` window by construction.
- **Triggers fire only for user-created snapshots**; compaction and statistics
  commits fire nothing. A failed fire is widened back to `last-window-to` on the
  next one (`trigger_firing.py`).
- **The meter is plan-time** (`opteryx/planner/data_processed.py`): per Scan,
  dense logical bytes of the referenced columns *after manifest pruning, before
  any predicate*, floored at `MINIMUM_BILLED_BYTES` (10 MB) per dataset. Billing
  is "on intent" by ruling (worker memory `billing-on-intent`, 2026-11-21).

### 1.2 What today's engine fix did and did not do

The derived tasks' watermark `ingest_ms > (SELECT MAX(ingest_ms) FROM target)`
is now a band join built from the one-row subquery leg, and the runtime one-sided
bound prunes the parquet scan (`RUNTIME_MINMAX_FILTER_DESIGN.md` §9.5). That cuts
real IO and decode. It does **not** cut `read_bytes`: at plan time the bound is
unknown, so every one of ~2,000 derived-task fires a day is metered as a read
of the referenced columns of the whole silver table. (The brief this document was
written from quoted ~11 TB/day against ~0.9 TB/day hourly. That figure was not
verified here, and ~2,000 is arithmetic, 7 tasks × 288 commits, not an observed
count. Both are owed measurements, §10. Nothing below depends on the exact
number, only on each fire being billed for the whole table.)

Silver itself is metered correctly: its bounds are literals bound at fire time
(`:parent_version`, `:current_version`, `NOW() - INTERVAL '1' HOUR`), so the
manifest prunes at plan time.

**So the meter problem is a planning problem, not a storage-format problem.** No
landing format changes it on its own (§5). Keep that in view through §2.

### 1.3 The forces

| force | what it wants |
|---|---|
| latency (security monitoring reads stdout/requests) | frequent commits |
| scan cost, footer fetches, plan time | few, large files |
| catalog load (manifest rewrite, snapshot docs, trigger fan-out) | few commits |
| exactly-once from an at-least-once source | a dedupe key and a bounded search for it |
| billing "on intent" | the plan must *know* how little it will read |
| time travel, schema change | immutable files, snapshots that stay readable |

---

## 2. Landing format

The user's starting idea is "land in something like Avro, compact into
Parquet". This section weighs it against the alternatives. Each option lists
trade-offs, build cost here, and what it leaves unsolved.

### L1. Small Parquet files + compaction (today)

Each drain writes a ~2.5 MB parquet file; compaction merges later.

- **For.** One format end to end, one scan path, manifest min/max on
  `ingest_ms` / `event_timestamp` prune at plan time, the writer is native
  (rugo), compaction already exists, time travel works unchanged.
- **Against.** Small files (§3). The bronze write itself is cheap at this
  volume; the costs are all downstream of the file *count*.
- **Build cost.** Zero for the format. Compaction policy changes are §3.
- **Leaves unsolved.** Nothing new — it is the baseline the other options must beat.

### L2. Avro landing, compacted to Parquet

Drain writes Avro object-container files into bronze; compaction rewrites them
as Parquet.

- **What Avro would buy.** A row format is cheap to *append* to — when the
  writer holds the file open. On GCS objects are immutable: every drain still
  writes a **new object** and makes a **new commit**. So Avro does not reduce
  file count, manifest growth, commit count or trigger fan-out. Those are the
  problems. The encode-cost saving is real but irrelevant at 2.5 MB / 5 min.
- **What it would cost on read.** Memory `format_scan_bench_ready_2026_10_25`
  (Mac, 8M rows): Avro pays ~+27–51 ms over the floor for *any* projection,
  ~7–50x Parquet on one-column queries, 1.3x at full width; ~295 ms cold start vs
  ~150 for Parquet. Avro carries no per-row-group statistics, so the only pruning
  is per-file manifest bounds. And Avro performance work is ruled out of scope
  (2026-10-25, "functional only"; still standing for Avro after ORC's 10-28
  exception).
- **For bronze specifically, the read gap mostly vanishes**: bronze is
  `entry` (one big JSON string) plus three small columns, and silver reads
  `entry` in full. Narrow-projection advantage is Parquet's strength and
  bronze doesn't exercise it. So Avro is *not much worse* here — and also
  *not better*.
- **Engine/catalog work it would need.**
  - catalog datasets dispatch on ONE format and enforce it (memory
    `skene_in_tree_and_format_dispatch`); a dataset holding Avro *and* Parquet
    files is a new catalog concept (per-entry format, mixed-format scans,
    pruning that knows which files have row-group stats);
  - Avro data files exist on the Iceberg path only (`ICEBERG_AVRO_ORC_DATA_FILES_DESIGN.md`);
  - the SQL engine cannot write Avro (ruled in `AVRO_WRITER_DESIGN.md`: the writer is
    rugo's, not the engine's) — fine for the Python drain, but silver/derived are
    INSERT tasks and would stay Parquet anyway, so Avro would only ever be bronze;
  - compaction would become a format conversion, not a merge.
- **Leaves unsolved.** Everything in §3–§6.

**Assessment: no.** Avro solves write cost, which we don't have, and leaves
file count, commit load and the meter as they are. Its one real argument —
"bronze stays verbatim and cheap to land" — Parquet already meets.

### L3. JSONL landing, compacted to Parquet

Bronze *is* JSON lines (`entry` verbatim). Landing raw `.jsonl` keeps it exactly
as Cloud Logging wrote it, and GCS `compose` can concatenate JSONL objects
server-side (up to 32 per call). Parquet cannot be concatenated that way, and
Avro only with header surgery.

- **For.** Most faithful bronze. Compose gives a cheap, decode-free "compaction"
  for bronze. JSONL is already a catalog dataset format.
- **Against.** Same mixed-format catalog work as L2 if bronze is ever compacted
  *to Parquet*; JSONL scans are the slowest of our formats; JSONL reads
  `ingest_ms` per line (no per-file column stats, unless the catalog records them
  at commit — it does for parquet via the writer's accumulator).
- **Leaves unsolved.** Commit count and the meter. Compose reduces bronze's
  object count only.

**Assessment:** only interesting if the architect wants bronze to be a literal
copy of the sink output *and* a format-native compaction. Not recommended over L1.

### L4. Inlined tier in the catalog (DuckLake-style "data inlining")

Small commits write their rows into the catalog's metastore instead of object
storage; a flush job later writes them out as a Parquet file. Readers union the
inlined rows with the files.

- **For.** Removes the small *file* entirely; a commit is one metastore write;
  latency is that write.
- **Against here.** Our metastore is a document store (Firestore documents have
  a 1 MiB limit; whether prod is Firestore or Postgres needs confirming — memory
  disagrees). 2.5 MB per stdout drain doesn't fit a document. Every scan would
  need a second, non-columnar source and a merge on read; the scan path is
  native, and the metastore client is Python. That is a Python data path into
  execution — against §1/§2 of the contract unless the inlined rows are handed
  over as an already-encoded block.
- **Build cost.** Large: catalog schema, a flush job, snapshot semantics for
  "rows not yet in a file", a native scan source.
- **Leaves unsolved.** The meter (inlined rows still need plan-time bounds).

**Assessment:** borrow the *idea* (commit small, flush to columnar later) via
compaction (§3); don't move row data into the metastore.

### L5. A stateful hot tier / WAL service

A service holds the recent minutes in memory (with Pub/Sub, or its own log, as
the WAL) and answers queries over them; the lake only gets whole, large files.

- **For.** Lowest latency; the lake sees few, large commits.
- **Against.** A stateful service in a platform whose workers are stateless
  spot VMs; a second query surface whose answers must agree with the lake;
  snapshots/time travel don't cover the hot tier; failure handling (who owns
  unflushed rows when a spot VM dies) is the hard part of every system that does
  this. Large build: it is a new product component.
- **Leaves unsolved.** Triggered tasks — they fire on *commits*, and the hot
  tier doesn't commit.

**Assessment:** out of proportion for 700 MB/day. Note it as the shape to reach
for if a customer needs sub-minute latency at high volume.

### L6. Pub/Sub is already the WAL — choose cadence per tier

Not a format: a cadence decision. Pub/Sub holds unacked messages for 7 days, and
the GCS sink keeps hourly files, so durability doesn't depend on committing often.
Commit frequency is purely a latency choice, and can differ per tier:

- bronze/silver at 5 min (what security monitoring needs);
- derived tables that nobody reads at 5-minute freshness (billing, catalog
  changes?) on a SCHEDULE … OVER silver (windowed batch fire, already supported
  by `trigger_firing.py`) at 15–60 min.

- **Build cost.** Configuration only (xb500 provisioning).
- **Leaves unsolved.** Bronze/silver still commit every 5 min.

**Assessment: yes, cheapest lever there is.** It needs the architect's per-table
freshness requirements (D7).

---

## 3. The small-file problem

At 288 commits/day per table, with no compaction:

| cost | where it bites | scale |
|---|---|---|
| manifest rewrite per commit | `append` reads + rewrites the cumulative manifest | O(N) per commit; O(N²) bytes/day |
| snapshot documents | one per commit, plus dataset doc CAS | 288/day/table; expiration has to sweep them |
| plan-time pruning | manifest is pruned in memory per query | O(N) per plan (cheap per entry; it is the footers that hurt) |
| footer fetch | gate + plan fetch one footer per surviving file | request-bound on the fleet (worker `fleet-perf-review-2026-11-05`: pypi_large at 18k files = 56k GETs, ~300 s of footer reads) |
| parsed-footer cache | 256 MB LRU; many small footers churn it | `footer_cache_thrash_*` memories |
| task scans | a band/watermark scan that prunes at runtime still *plans* over all N | billed as N (§5) |

Pruning keeps silver's per-fire reads to ~1 file, so the *read* side of small
files is mostly a problem for **ad-hoc queries over a day or more** and for
**plan time**, not for the tasks.

### 3.1 Compaction as it stands vs a streamed table

Compaction (`opteryx/planner/compaction/constants.py`) aims at 4 GB files, treats
< 512 MB as "small", and its brute rule merges sub-floor files toward the target.
At 2.5 MB/commit stdout reaches 512 MB in about 17 hours. The policy is sized for
bulk loads, not drip feeds:

- **Write amplification.** Each brute pass toward 4 GB re-reads and rewrites the
  growing merged file, so a byte can be rewritten many times before it settles.
  Compaction also re-encodes at the "storage" profile (memory
  `byte_copy_merge_does_not_fit_compaction_2026_11_17`).
- **Non-convergence traps already seen**: one-file-per-262k-batch (fixed),
  FINAL on a single overlap component (`optimize_final_partial_nonconvergence`,
  open).

### 3.1a Bronze: stop compacting? No — compact only cold windows

Stopping bronze compaction outright doesn't work:

- **Retention depends on it.** `xb500 provision_raw_log_retention` keeps 183
  days and ages rows out with a row `DELETE` (merge-on-read delete files). Its
  own docstring relies on landings being compacted into larger files. Without
  compaction a streamed stream reaches ~288 × 183 ≈ 53,000 files, about three
  times the pypi_large case (18k files → 56k GETs, worker memory
  `fleet-perf-review-2026-11-05`). The retention deletes would also pile up as
  delete files that nothing ever folds back in.
- **But young bronze files gain nothing from compaction.** Silver reads one
  commit window, which `ingest_ms` pruning makes a one-file read. Compaction is
  also the only second writer on bronze, so the only thing that can make a drain
  lose its CAS (§3.4).

**Proposal (C0):** bronze compacts only `ingest_ms` windows older than a cutoff
(default 24 h), into one file per `ingest_ms` day, and never touches younger
files. That keeps the file count at ~183 + 288, keeps compaction away from the
window silver is about to read, and makes a drain race very unlikely. With day
files, retention could later become a whole-file drop (a metadata commit)
instead of row deletes; that is a separate decision. Silver can follow the same
rule. Its young files serve the dedupe anti-join's last-hour read, which prunes
by `event_timestamp` and is fine on per-commit files.

### 3.2 Option C1 — tiered (log-structured) compaction for streamed tables

ClickHouse-style levels: e.g. L0 = commit files; when there are ≥ k L0 files in
an hour, merge them into one L1 hour file; ≥ k L1 in a day → one L2 day file;
L2 grows into the existing 4 GB regime. A byte is rewritten ~once per level
(3–4 times), and the file count stays at roughly *k per level*.

- Keeps files aligned to `ingest_ms` ranges, so plan-time pruning on the
  watermark column stays exact and gets *better* (fewer, still-narrow ranges).
- Fits the existing machinery: a selection rule in `selection.py`, the
  maintenance lease, a `compact` commit (rebase-safe, fires no trigger).
- **Build cost.** Moderate: a new selection rule + a table property marking a
  dataset as streamed (or inferring it from commit rate). Python planning side
  only; the merge itself is the existing native rewrite.
- **Leaves unsolved.** Manifest rewrite per commit (§3.3), the meter (§5).

### 3.3 Manifest rewrite per commit

Today every commit copies the parent's cumulative parquet manifest and adds one
entry, so commit cost grows with the table's file count.

**Avro manifests like Iceberg? No.** Iceberg's gain is *reuse*: a snapshot points
at a manifest list, and an append adds one small manifest while referencing the
old ones. That comes from the structure, not from Avro. Avro would make planning
slower: the catalog's own COMPACTION.md puts Parquet manifests at 10–50x faster
to plan from, and our Avro scan is functional-only by ruling. Keep Parquet;
change the structure. Options, smallest first:

- **C2a. Delta manifest per commit, full manifest at compaction.** *Recommended.*
  An append writes a tiny manifest holding only its new entries. Its snapshot
  points at the last full manifest plus the chain of deltas since then.
  Compaction already rewrites the file list, so it writes a fresh full manifest
  and resets the chain. Commit cost no longer grows with the table. A reader
  merges one full manifest plus at most the deltas since the last compaction,
  at most ~288 for a 5-minute table compacted daily (C0), fewer with C1. Needs:
  a snapshot that names more than one manifest file (catalog format change);
  the planner's manifest load and cache (keyed today on
  `manifest-<snapshot_id>.parquet`, memory `cloudrun_ephemeral_disk_plan`)
  to merge a chain; expiration/orphan sweeps that treat a delta as live while any
  retained snapshot's chain names it.
- **C2b. Full manifest every k commits (Delta Lake checkpoint).** Same shape as
  C2a, but the full manifest is written on a commit count, so it doesn't depend on
  compaction running. Bounds the chain at k even on a table nobody compacts.
  C2a and C2b combine naturally: full at compaction *or* after k deltas,
  whichever comes first.
- **C2c. Two-level manifest list (Iceberg).** The general form: segments shared
  across snapshots, with background segment merges. Most build. Shared manifests
  in expiration are exactly where the 2026-08-05 data loss happened (memory
  `ichnos_expiration_data_loss_recovery`). C2a/C2b get most of the benefit with a
  linear chain that is easier to reason about.
- **C2d. Keep the cumulative manifest, make it cheaper.** Copy the parent's row
  groups byte for byte and add one row group (the `patch_columns` technique),
  and/or keep the parent manifest in memory in the drain, since bronze has one
  writer. Cuts CPU and the parent read. Bytes written still grow with table size.
  No format change.

All of C2a–C2c change the snapshot → manifest relation, which is an
architect decision (D9). Measure first: manifest bytes and append latency on
`raw_logs.stdout` after 24 h of 5-minute commits (§10).

### 3.4 Interactions: snapshots, time travel, ADD COLUMN

- **Snapshots and time travel.** Compaction is a new snapshot with new files;
  old snapshots keep old files until expiration. 288 user snapshots/day/table
  plus compaction snapshots inflate the chain expiration has to walk and sweep
  (`expiration-job-oom` in catalog memory). A retention window of days means
  thousands of snapshots per table, each pinning its files, including the
  pre-compaction small files. Tags pin retention (ruling 2026-08-25). A decision
  is needed on snapshot retention for streamed tables (D6).
- **Compaction vs the bronze single-writer invariant.** Compaction is a second
  writer on bronze. Read (not tested): if a compaction commits between the
  drain's `_ingest_ms` read and its append, the append loses the CAS and the
  drain fails before ack → redelivered → deduped. If the append were ever made
  rebase-safe (as `add_files` is), the commit's parent would become the
  compaction snapshot `S_c > ingest_ms`; the trigger window `(S_c, S_new]` would
  exclude those rows, and only the widening back to `last-window-to` saves them.
  That widening rule is now load-bearing for correctness — make it explicit, or
  keep `append` non-rebasing for bronze.
- **ADD COLUMN on a streamed table (the sharp one).** `Dataset.alter_columns`
  (opteryx-catalog `dataset.py:1883`) rewrites **every** current file, then writes
  the new schema document, then `truncate_and_add_files` — a non-rebase-safe
  commit guarded by CAS. On a table committing every 5 minutes, an ALTER that
  takes more than a few minutes **will** lose the race to a drain or a task
  INSERT. When it does, the schema is already new and the snapshot still lists the
  old files: the inconsistent state the docstring warns of, hit almost every time
  rather than once in a while. It also doesn't take the maintenance lease, so it can
  overlap a compaction too. Small files make it worse: hundreds of objects to patch.
  Options, from least to most change:
  - **A1 Quiesce.** ALTER on a streamed table must take a write lease that the
    drain and the task INSERTs respect (pause, then resume); rewrite after the
    schema write, retry the commit under the lease. Operational, small build.
  - **A2 Reorder + retry.** Rewrite files first, write schema and snapshot
    together, rebase the file list over appends that landed meanwhile — those
    files also need patching, so loop until there is nothing to patch. Needs the
    catalog to commit schema and snapshot atomically (it can't today).
  - **A3 Schema-on-read for ADD COLUMN.** A missing field id reads as NULL (or a
    stored default). No rewrite; ADD is metadata-only.

  **Architect, 2026-12-07:** ADD COLUMN was always meant to be a *schema
  update*, not a file rewrite. So A3 is the direction. It is in flight in its
  own session (metadata-only ADD COLUMN), which will bring back the open points
  before building: what a non-null `DEFAULT` means without a rewrite (the
  fill-value ruling `column_default_is_a_fill_value_not_a_constraint` assumes
  one), the catalog's "reads need to know nothing about schema generations"
  posture, and whether DROP/retype stay rewrites. A1 still matters for any
  column DDL that keeps a rewrite.

---

## 4. Query side: hot plus compacted

With L1 + C1 there is no separate "hot tier": hot files are just young L0 files
in the same dataset, so a query is a single scan over one manifest. That is the
main argument against a format split (L2/L3) or a stateful tier (L5): those make
every reader a union with two pruning stories.

- **Pruning.** Fine as long as files stay narrow on `ingest_ms`/`event_timestamp`.
  Tiered compaction must merge *adjacent* windows only, or a day-level file
  spanning one stray late event widens its `event_timestamp` range and stops
  pruning the dedupe window.
- **Dedupe (silver).** `DISTINCT ON` + anti-join over `event_timestamp >= NOW() - 1h`.
  It's lossy by design for a redelivered copy of an entry more than an hour
  old (documented in xb500). It's also non-deterministic on replay: re-running the
  same window later sees a different `NOW()`. Two alternatives:
  - **anti-join over the last k *commits*** (by version, via §5's delta read) —
    deterministic and replayable, bounds the search by redelivery time
    (ack deadline 600 s ≈ 2–3 drains) instead of event age, which is the actual
    property of the failure (redelivery follows the drain);
  - **dedupe at the drain** on Pub/Sub `message_id` against the previous k
    bronze commits — rejected by bronze's "bronze is what arrived" principle;
    listed only to say it was considered.
  Pub/Sub *exactly-once delivery* subscriptions narrow redelivery but don't
  remove it (an ack after a successful commit can still fail), so dedupe stays.
- **Watermarks (derived).** `ingest_ms > (SELECT MAX(ingest_ms) FROM target)` is
  correct and self-healing (xb500's reasoning holds). Its only problem is the
  meter (§5).
- **Avro scan cost** matters only under L2, and §2 already declines L2.

---

## 5. Billing / metering

`read_bytes` = referenced columns × rows after *plan-time* manifest pruning.
Runtime pruning (band bound, row-group skipping) is deliberately not credited
("bill on intent"). Per derived-task fire today, the plan cannot see the
watermark value, so the bill is the whole silver table's referenced columns.

What each option does to it:

| option | effect on per-fire `read_bytes` |
|---|---|
| L2 Avro / L3 JSONL / L4 / L5 | none on derived tasks (they read silver, which stays Parquet) |
| L6 cadence | fewer fires × same per-fire bill: linear saving (5 → 60 min = 12x) |
| C1 tiered compaction | none per fire (still the whole table); fewer files = cheaper plans |
| **M1 plan-time fold of the watermark** | bill drops to the ~1 file that holds new rows (+ the 10 MB floor) |
| **M2 snapshot-delta read** | bill = exactly the files the triggering commit added |
| M3 bill runtime bytes | rejected by the 2026-11-21 ruling; listed for completeness |

### M1 — fold a manifest-answerable scalar subquery at plan time

`SELECT COALESCE(MAX(ingest_ms), 0) FROM target` is already answered from
manifest statistics without a scan (memory `format_scan_bench_ready_2026_10_25`:
plain MIN/MAX/COUNT are statistics answers). If the planner evaluates such an
uncorrelated, statistics-only subquery **during planning** and substitutes the
literal, the outer predicate becomes `ingest_ms > <literal>`, the manifest prunes
at plan time, and the meter is right by its existing definition. "Intent" is then
honestly small: the plan really does know it reads one file.

- **Correctness guards (must refuse to fold, not approximate):** target has
  merge-on-read delete files (manifest MAX may be a deleted row → watermark too
  high → rows skipped forever); stats missing or inexact for the column; the
  subquery has a predicate the manifest can't answer exactly. A refusal keeps
  today's runtime band-join path, so it is never a wrong answer — only an unfolded
  bill.
- **Interaction with today's fix.** The runtime band bound remains the path for
  subqueries that can't be folded; M1 is the plan-time version for the subset
  that can.
- **Plan-time cost.** Reading the target's manifest at plan time, which binding
  already does.
- **Build cost.** Small-to-moderate, Python planning: an optimizer strategy
  that recognises the shape and asks the existing stats-answer path for the value.
- **Leaves unsolved.** Folding a value read at plan time puts a snapshot of the
  target into the plan. The task's INSERT commits against the target later, and the
  single-writer-per-target property of these tasks is what makes that safe —
  state it as a precondition.

### M2 — snapshot-delta read bound to the trigger window

The derived tasks are already fired by silver commits, with silver's
`:parent_version`/`:current_version` bound. They can't use them only because
silver rows carry *bronze's* clock. A read form like

```sql
SELECT … FROM opteryx.ops.stdout_log CHANGES BETWEEN VERSION :parent_version AND :current_version
```

(syntax illustrative; Iceberg calls this an incremental append scan) would plan
as "the manifest entries present at `current` and absent at `parent`" — a
manifest diff, at plan time, exact. No watermark column, no subquery, the meter is
right by construction, and dedupe-over-last-k-commits (§4) falls out of it.

- **Correctness.** Exact for a window of append commits. A widened window
  (after a failed fire) may span a compaction, which removes and adds files
  without adding rows — a naive path diff returns the compacted file and
  re-delivers old rows. Needs per-entry lineage (the snapshot that *added the
  rows*; Iceberg keeps `added_snapshot_id` / sequence numbers and skips `replace`
  snapshots). The catalog's manifest entries carry no such field today (grep of
  `manifest.py` found none) → catalog change. Refuse windows that span
  delete/overwrite/truncate commits.
- **Build cost.** Moderate-to-large: SQL surface (dialect — architect's), binder,
  catalog manifest lineage field, expiration must keep `parent` readable while a
  window over it is outstanding.
- **Leaves unsolved.** Nothing in this list, for append-only sources; it is the
  designed answer where M1 is the patch.

### The floor

Each billed scan costs at least 10 MB. With M1/M2, per-fire reads fall below it
and the floor becomes the bill: ~2,000 derived fires/day × (source + target
scan) × 10 MB ≈ 40 GB/day for the derived tier alone — far below a whole-table read per fire,
but it scales with cadence, which is an argument for L6.

---

## 6. Commit and trigger model

- **Single-writer bronze** is right and should stay: it is what makes the
  `ingest_ms` window exact. Compaction is the exception (§3.4).
- **Trigger fan-out.** 1 bronze commit → 1 silver task → up to 7 derived
  tasks, each a job, a plan and a commit. At 5 min that's ~2,600 jobs/day for
  two streams; per memory `fleet-perf-review-2026-11-05`, small background jobs
  spend ~1.5 s planning. L6 is the lever; M1/M2 make each one cheap.
- **Commit cost** per append: one data object, one manifest read + write (O(N)),
  one snapshot doc, one CAS on the dataset doc, trigger evaluation. Fine at
  12/hour/table while compaction keeps N small; C2a (§3.3) if not.
- **Exactly-once** = at-least-once landing (ack after commit) + key dedupe in
  silver. The remaining hole is a redelivered copy outside the dedupe search
  space; §4's commit-bounded dedupe closes it deterministically.

---

## 7. Prior art — what to borrow

| system | mechanism | borrow? |
|---|---|---|
| Iceberg | manifest list reusing manifests across snapshots; incremental append scan by snapshot range; `added_snapshot_id` lineage; `replace` snapshots skipped by incremental reads; merge-on-read deletes | **lineage + incremental read (M2)**; manifest *reuse* yes, as a linear delta chain (C2a/C2b) rather than a shared list (C2c); Avro manifests no; MOR deletes we already have |
| Delta Lake | JSON commit log + parquet checkpoint every N commits; Change Data Feed | **checkpoint every k commits = C2b**; CDF ≈ M2 |
| Kafka → lakehouse (Connect S3/Iceberg sinks, Flink) | commit every 1–10 min; offsets stored *in the table commit* for exactly-once; separate compaction job | the cadence norm (we're in it); offsets-in-commit don't map — Pub/Sub has no offsets, which is why dedupe stays |
| ClickHouse MergeTree | every insert = immutable part; background size-tiered merges; "too many parts" back-pressure | **tiered compaction (C1)** and an explicit *file-count* trigger and alarm per streamed table |
| DuckLake | small inserts inlined into the catalog DB, flushed to parquet later | the idea only (§2 L4); our metastore can't hold the rows |

---

## 8. Recommended shape (for ruling)

1. Keep **Parquet** landing (L1). Don't adopt Avro or JSONL for bronze.
2. **M1** now (small; fixes whole-table metering for the existing watermark tasks
   under its current definition), with fold-refusal guards.
3. **C0** for bronze (compact only windows older than ~24 h, into day files) and
   **C1** tiered compaction for other streamed tables, with a file-count alarm.
   **C2a** delta manifests with a full manifest at compaction, once measured.
4. **L6** per-table cadence once freshness needs are stated.
5. **Metadata-only ADD COLUMN (A3)**, in its own session; **quiesce (A1)** for
   any column DDL that still rewrites.
6. **M2** as the designed incremental-read primitive, after M1, with the
   manifest lineage field; then move silver dedupe to commit-bounded.
7. Measure manifest growth before C2a; build it if commit latency or manifest
   bytes grow materially over a day.

## 9. Decisions for the architect

| # | decision | options | recommended default |
|---|---|---|---|
| D1 | Bronze landing format | Parquet (L1) / Avro (L2) / JSONL (L3) | **Parquet** — Avro solves write cost we don't have, keeps every real cost, and adds a mixed-format catalog |
| D2 | Fix the meter for watermark tasks | M1 plan-time fold / M2 delta read / both / leave | **M1 now, M2 as the designed follow-up** |
| D3 | Billing stays plan-time ("intent") | keep / bill runtime | **keep** — M1/M2 make intent accurate instead |
| D4 | New SQL surface for incremental reads (M2) | add (syntax TBD) / no | **add, after M1**; dialect is yours |
| D5 | Compaction policy for streamed tables | tiered C1 / current brute / none; bronze: C0 cold-only / none | **bronze C0** (≥ 24 h old, day files; not "none": 183-day retention would mean ~53k files); others **tiered**, adjacent `ingest_ms` windows only; per-table file-count alarm |
| D6 | Snapshot retention for 5-minute tables | same as others / shorter / keep only compaction snapshots past X h | **shorter for streamed tables** (e.g. 5-min snapshots for 24 h, then only daily-tagged); needs your number |
| D7 | Commit cadence per tier | 5 min everywhere / per-table | **per-table**: bronze+silver 5 min; derived on SCHEDULE … OVER at 15–60 min unless a reader needs fresher |
| D8 | ALTER on a streamed table | A1 quiesce lease / A2 reorder+rebase / A3 schema-on-read ADD | **A3 for ADD, as you stated** (in its own session; its sub-decisions come back to you); A1 for DDL that still rewrites |
| D9 | Manifest structure | keep cumulative (C2d cheaper copy) / delta + full-at-compaction (C2a) / every-k checkpoint (C2b) / two-level list (C2c); Parquet, not Avro | **C2a + C2b combined** if the measurement shows growth; C2d only as a stopgap |
| D10 | Silver dedupe bound | `NOW() - 1h` / last k commits | **last k commits** once M2 exists; keep `NOW()` until then |
| D11 | Make bronze `append` rebase-safe | no / yes with explicit window-widening contract | **no** — losing the race is a redelivery, which is already handled |
| D12 | Stateful hot tier (L5) | no / later | **no** at this volume; revisit for a sub-minute customer |

## 10. Owed measurements (before or during build)

- manifest bytes and append commit latency on `raw_logs.stdout` after 24 h of
  5-minute commits (decides D9);
- the actual derived-task `read_bytes` per day and fire count (the 11 TB/day
  figure in §1.2 is unverified);
- per-fire `read_bytes` and `io_bytes_fetched` for one derived task before/after M1;
- files per streamed table per day, and footer-fetch time for a one-day ad-hoc
  query, before/after C1;
- whether the prod metastore is Firestore or Postgres (memory conflicts; matters
  only if L4 is ever reconsidered).
