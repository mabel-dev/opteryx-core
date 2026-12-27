# String arena forms, and filtering on FSST codes

Status: **PROPOSED 2026-12-27**, not implemented, nothing timed for this design. Decisions for
the architect are in §8.

This is the scan-side design that `docs/VORTEX_FORMAT_PROPOSAL.md` §9.12.11 F5 says is owed. It
also sets the rule for how far a compressed string may travel through the engine.

## 1. Summary

A string column can reach the engine in one of three forms. The planner picks, per column, from
how the query uses it.

| Form | Arena holds | Picked when | State |
|---|---|---|---|
| Elided | nothing, lengths only | every use is answered by the length | exists (`LengthOnlyColumnStrategy`) |
| Coded | FSST codes | every use is on a list proven to work on codes | **stage 2, not proposed for building** |
| Plain | the bytes | everything else | exists |

Work is in two stages:

- **Stage 1 (proposed):** test `=`, `<>` and `IN` on the codes *inside the Vortex scan*, then
  decode only the rows that pass. What leaves the scan is a plain arena, as today. No slot,
  struct, kernel or optimizer change.
- **Stage 2 (not proposed yet):** let the coded form leave the scan. §6 records the rule it would
  have to follow and what must be measured first.

The aim is speed, not memory.

## 2. Where it applies

Only columns **already stored** as FSST. Compressing during the scan is feasible but not proposed;
§2.1 says why.

That makes the reach narrow today, and this is the main argument against building it now:

- Parquet has no FSST encoding. Every data file SQL writes is Parquet (`VORTEX_FORMAT_PROPOSAL.md`
  D6, superseded 2026-12-11).
- FSST strings therefore come only from Vortex files made elsewhere, or by
  `write_vortex(posture="remote")`.
- For Parquet, the matching work was testing `LIKE 'x%'`, `LIKE '%x'`, `=` and `IN` on raw pages.
  It needs no FSST and is built (2026-12-27, `docs/PARQUET_PAGE_SEARCH_DESIGN.md` §11).

### 2.1 Compressing at scan time

Raised by the architect 2026-12-27. It would cover every format, including Parquet.

**Why it is not proposed for speed.** After a page is unpacked its text is already plain in memory.
A stored FSST array gives us the codes for nothing and saves a decode; compressing at scan pays for
the codes and saves no decode. `skene/BENCHMARKS.md`, one core:

| Step | Speed | Per byte |
|---|---:|---:|
| FSST compress | 385 MB/s | 2.6 ns |
| zstd-1 decompress | 1,552 MB/s | 0.64 ns |

So it costs about four times what unpacking did. Against that, codes at about 0.37x the size make
later copies, hashes and long compares cheaper. Those run at several GB/s on plain text, so a string
would have to be reused dozens of times to pay. **That is an estimate, not a measurement.** `=` and
`IN` gain little, because length and the slot's prefix already reject most rows. `LIKE '%x%'` gains
nothing, and returning rows to the client gets slower.

**What it has that stored FSST does not: one shared symbol table.** Vortex has a table per array, so
codes cannot be compared across batches. At scan we could train one table per column for the whole
query. Equal strings would then have equal codes in every batch, so `GROUP BY`, `DISTINCT` and joins
could work on codes. A join needs the same table on both sides. Costs of its own:

- The table must be trained, on a sample, before any worker compresses.
- A sample that does not represent the column compresses badly. Answers stay exact, because 255
  escapes any byte the table lacks.
- Everything leaving the scan is coded, so it needs all of stage 2 (§6) first.

**Where it could still pay:**

- **Spill or memory pressure.** Smaller strings may avoid a spill or shrink it. Compress at that
  point, on the rows that survived, not every row at scan. This is a memory gain, which is not the
  aim here.
- **Dictionary values.** Each distinct value is compressed once, so it is cheap. The gain is small
  too: filters already test each value once.

**The test that would settle it** (not run): a standalone `GROUP BY` on ClickBench `URL`, plain
against codes under one shared table, counting training and compression. If codes lose there, drop
scan-time FSST.

## 3. What happens today

1. `_compile_vortex_scan` (`compiler.py`) reads the projection plus the predicate's columns.
2. `VortexScan::decode_unit` decodes every row of all of them. `decode_fsst` decodes a range's
   codes in one run and cuts the result into slots.
3. A relocated `ExprFilter` runs the whole predicate over the decoded rows, and a `Select` drops
   the predicate-only columns.

The only data skipped is by zone bounds, and only for integer, date and timestamp terms. The
two-pass scan for `ORDER BY … LIMIT` also evaluates its predicate on decoded vectors.

## 4. Stage 1: test in the scan

### 4.1 Why comparing codes is exact

- Decoding is a function, so equal codes mean equal strings.
- `rugo_fsst::Encoder` is deterministic, so equal strings under one symbol table have equal codes.

So a row equals a literal exactly when its codes equal the literal's codes, **if the same encoder
made both**. If not, rows are silently dropped. That condition is the whole risk.

- Writer and scan must call the same `Encoder::encode`. No second, "faster" literal encoder.
- For files written by `vortex-data`: our encoder reproduced all 54 test arrays byte for byte
  (F4), but arrays under dictionary values were not covered. Decision 2 in §8.
- Vortex uses one symbol table per array, so the literal is encoded again for each array.

### 4.2 Which filters

A pushed conjunct is tested in the scan when it is `column = literal`, `column <> literal` or
`column IN (literals)` on a string column. `NOT IN`, anything inside an `OR`,
and any expression over the column stay in the `ExprFilter`.

| Filter | Stage 1 | Why |
|---|---|---|
| `=`, `<>`, `IN` | on codes | exact, no decode |
| `LIKE 'x%'` | no | needs a partial decode of each row. A code is 1–8 bytes, so at most as many codes as the prefix has bytes. Possible follow-on |
| `<`, `>`, `BETWEEN` | no | codes do not keep string order |
| `LIKE '%x'` | no | codes cannot be read backwards: 255 may be an escape or an escaped byte |
| `LIKE '%x%'` | no | decode the run, then use today's byte search. Searching codes needs an automaton |

Slots do not exist for a coded array inside the scan, so the slot's 4-byte prefix cannot answer
`LIKE` here. That only becomes possible in stage 2.

### 4.3 The test, per array

The writer chooses an encoding per chunk and keeps FSST only when it is smaller, so one column can
mix encodings. Every encoding must give the exact answer:

| Array | Test |
|---|---|
| `vortex.fsst` | code length from the code offsets, then `memcmp` with the encoded literal |
| `vortex.dict` | test each value once, by the value array's own rule, then test the row's code |
| `vortex.constant` | one test |
| `vortex.varbinview` | length and prefix from the view, then the bytes |
| anything else (`onpair`, `varbin`, …) | decode the array, then compare the values |

NULL rows never pass, including for `<>`. An `IN` list holding a NULL stays in the `ExprFilter`. The empty string has an empty code string and needs no special case.

Because the test is exact, the conjunct is **removed** from the `ExprFilter`. Leaving it there
would not catch a wrongly dropped row, and would force the column to be decoded.

### 4.4 Which rows to decode

1. Test each scan conjunct, cheapest encoding first, and AND the row masks.
2. No row passes: the unit is done and no other column is decoded.
3. Otherwise decode the remaining columns for the rows that pass.
4. A column used only by scan conjuncts is never decoded.

FSST rows decode one at a time through the code offsets. When most rows pass, decoding the whole
run and gathering is likely cheaper, because it is one loop with no per-row setup. The crossover
is measured in §7, not guessed. Other encodings decode the span from the first passing row to the
last, then gather, as the two-pass scan's second pass does.

### 4.5 Interface

- **Planner to scan:** string terms beside today's `PruneTerm` list: decode index, op
  (`Eq`, `NotEq`, `InList`), literal bytes. The compiler splits the predicate: string terms to the
  scan, the rest to the `ExprFilter`.
- **Scan to engine:** a unit returns only passing rows. `EXPLAIN ANALYZE` must report rows before
  and after the scan's test.
- **Later consumer:** the two-pass scan's first pass can use the same test. Not in stage 1.

### 4.6 Costs to watch

- Building an `Encoder` fills a 65,537-entry table. That is per array, and a unit is 65,536 rows,
  so it could cost a noticeable share of the test. Measure it. Building once per symbol table and
  sharing across a file's units is the first remedy.
- `<>` usually passes nearly every row, so it does the test and then decodes almost everything.
- Remote files: bytes read should not change. The gain is CPU only.

## 5. What does not change

- The 16-byte slot. The dead `hash32` bytes stay dead (`draken/docs/design/E40_8byte_string_prefix.md`).
- `DrakenStringArena`, `str_data()` and every kernel.
- The Vortex writer. D13 already fixed what it must produce.

## 6. Stage 2: a coded arena beyond the scan

Not proposed for building. Recorded so stage 1 does not close it off.

**The rule is an allow-list, never a block-list.** "Coded unless there is a `LIKE '%x%'`" means
any use we forget reads codes as text and returns a wrong answer. Plain is the default. A column is
coded only when *every* use in the plan is proven safe, by the same exhaustive walk
`LengthOnlyColumnStrategy` makes. That walk has been wrong twice, over `CASE` and plain `DISTINCT`;
both crashed on the trap offset instead of returning wrong rows.

| Use | On codes? |
|---|---|
| `=`, `<>`, `IN` with a literal | yes |
| length (not NVARCHAR, which counts codepoints) | yes, the slot keeps the decoded length |
| case-sensitive `LIKE` prefix of up to 4 bytes | yes, from the slot |
| returned to the client | yes, decoded at the edge |
| `GROUP BY`, `DISTINCT`, joins | only within one symbol table: no for stored FSST, yes with a table shared by the query (§2.1) |
| concat | no |
| ordering, `LIKE '%x%'`, substring, any other function | no |

It would also need:

- **Loud failure.** `str_data()` returns a raw pointer, at about 170 call sites. An unaware reader
  must crash or raise, never see codes as text. `payloads_elided` is the precedent: an explicit
  field that defaults to "plain".
- **A code length per long string.** `skene/BENCHMARKS.md` says this must take the slot's dead
  4 bytes. Storing it in the arena just before the codes is an untested alternative that would
  leave them free.
- **Several symbol tables per vector**, or a decode whenever batches are combined.

**When it could pay:** a step after the scan discards most rows, such as a selective join carrying
`description`. If most rows survive, everything is decoded anyway. Do not start until a profile of
such a query shows string decode as a large share.

## 7. Tests and measurement

### 7.1 Tests

- **Oracle:** each filter gives the same rows with the scan test and with decode-then-filter. Cover
  every encoding in §4.3, mixed-encoding columns, NULLs, empty strings, 12- and 13-byte strings,
  bytes needing the 255 escape, all-pass, none-pass, and literals absent from the file.
- **Encoder:** `make fsst-test` stays the guard on writer and scan sharing `encode`. Extend the
  conformance test to FSST under dictionary values before foreign files are armed for them.
- **Mutation check:** break the literal encoding on purpose; the oracle must fail.
- `make q`, `make rt` and the Vortex tests while working; `make slt` and `make ci` for sign-off.

### 7.2 Measurement

A/B against decode-then-filter on the same file, arms interleaved, short runs, ARM and x86. Score
decode CPU per unit and wall time.

| Query | Expected |
|---|---|
| `=` on a high-cardinality FSST column, few matches | faster |
| the same, also returning other wide columns | faster |
| `IN` with 1, 10 and 100 literals | faster, less so as the list grows |
| `<>` matching nearly every row | flat; this is the cost case |
| `=` on dictionary values | flat or faster |
| `LIKE '%x%'` | flat; must not slow down |

Use real long text: ClickBench `URL` and `SearchPhrase`, and NVD `description` and `cve_id`. A CVE
id is about 14 bytes, so it may compress little; check that the writer keeps FSST for it at all.

Then take out one at a time: `<>`, `IN`, per-row decode, dictionary values. Anything that does not
pay is deleted. If `=` with few matches is not clearly faster, the whole of stage 1 is dropped.

## 8. Decisions for the architect

1. **Build stage 1 now?** The Parquet raw-page filters, which this was to wait for, are built.
   Recommended: still wait, until tables we query are stored as FSST. SQL only writes Parquet, so
   few can use this yet (§2).
2. **Arm files not written by rugo?** Recommended: yes for `vortex.fsst` arrays, where conformance
   passed. For FSST under dictionary values, decode the values and compare until that is tested.
   Dictionary values are few, so this costs little.
3. **Is an allow-list the rule for stage 2?** Recommended: yes, whenever stage 2 is taken up.
4. **Compress at scan time?** Recommended: no, for speed. Revisit only if the `GROUP BY` test in
   §2.1 favours codes.

## 9. Work, stage 1

1. Conformance test for FSST under dictionary values.
2. The per-array test in `rugo/src/vortex/`, with its oracle. No engine change before it passes.
3. `decode_unit` returning only passing rows; per-row FSST decode.
4. The predicate split in `_compile_vortex_scan`, and the `EXPLAIN ANALYZE` row counts.
5. Measure (§7.2) and delete what does not pay.
6. Update `VORTEX_FORMAT_PROPOSAL.md` F5 to point here.
