# Case-insensitive page search: `ILIKE '%x%'` on raw page bytes

**Status:** RULED 2026-12-03. D1 (b): page search plus the per-value kernel. D2 (a): `ci` flag on kinds 4/5. D3: decline NVARCHAR with a non-ASCII needle. D4: NOT ILIKE in v1. D5: `MATCH` in the GAR wheel only, compile-time. D6 (iii): ILIKE variants of Q21–Q23, plus a fleet telemetry count. Stage 0 done (§8a).

**Built 2026-12-03 (Stages 1–2, per-value only):**
- `_simd_pair_find<CI>` (NEON/AVX2 `lo | UP` per anchor), `simd_find_ci` / `simd_contains_ci` (first/last anchors; 1-byte needles via two bounded `memchr`).
- `fk_contains_hit`'s ASCII case-insensitive branch now calls `simd_contains_ci`, replacing the scalar O(n·m) loop. NVARCHAR keeps `draken_utf8ci`.
- Tests:
  - `simd_find_test.cpp` CI oracle: mixed-case haystacks; non-folding neighbours `@ [ \` {`; high bytes; every haystack byte 0–255 against every folded needle byte; mutation-checked.
  - `regressions/ilike_contains_simd.slt`, with every answer taken from the pre-swap build.

**Built 2026-12-03 (Stage 3, page search 4b + §5 plumbing):**
- `simd_pick_pair_ci` (a letter scores both cases) and `simd_find_ci_pair`; `mark_values_containing<CI>`, which throws on a needle that is not ASCII-lowercased.
- `ValuePredicate::ci` → both `mark_values_containing` sites (PLAIN data pages; dictionary entries, which also drive the dictionary skip). `add_str_pred(..., ci)` refuses `ci` outside kinds 4/5.
- `_try_extract_str_func` extracts `IInStr`/`NotIInStr` with the needle ASCII-lowercased; it declines NVARCHAR with a non-ASCII needle (D3), and any subject with no planned type or a non-string type. `str_preds` carries `(kind, [bytes], ci)`.
- Tests:
  - `simd_find_test.cpp`: CI page search vs a per-value oracle (prefix bytes that are letters of either case or their neighbours); the upper-case-needle throw; the case-aware pair pick; the §2 Unicode sweep over every codepoint. Mutation-checked.
  - `test_page_search.py`: the CI oracle grid over every file shape (ILIKE / NOT ILIKE, second conjunct, VARCHAR non-ASCII needle). NVARCHAR, ASCII needles searched and non-ASCII declined, on a VARIANT `->>` path; arming every NVARCHAR needle instead gives wrong answers there.

**Built 2026-12-03 (SVE2 `MATCH`, D5):**
- `_simd_match_ci_blocks` in `simd_find.h`, compiled only when `__ARM_FEATURE_SVE2 && __ARM_FEATURE_SVE_BITS == 128` (the GAR aarch64 wheel); every other build keeps NEON / AVX2.
- It serves both the page search and the per-value path. The `{lo, UP}` set is one 16-bit `svdup`, not a per-call store and reload.
- On n4a (§8b) it is exact and faster per page and per value.

**Stage 4 run 2026-12-03 (§8c).** The selective ILIKE queries win on both machines; the no-prune canary regresses (Mac 1.12×, n4a 1.65×). **Canary RULED 2026-12-03: accepted. ILIKE keeps the page search on the same terms as LIKE; the high-match cost (about +50% on n4a for both) is a page-search problem, not an ILIKE one.**

**Found while building Stage 3:**
- **Plain NVARCHAR columns are never pushed to the scan.** NVARCHAR is not in `PUSHABLE_TYPES`. The only NVARCHAR subject the page search can see is a VARIANT `->>` text path (bound NVARCHAR).
- **§2's argument assumes valid UTF-8.** `utf8codepoint` decodes an overlong or truncated sequence by its lead byte, so bytes `C1 21` decode to U+0061 `a`. On such bytes the kernel can see an ASCII letter the byte search cannot, and the page search would drop a row the kernel keeps. VARIANT strings are UTF-8 by spec and by our writer. The remaining exposure is a foreign file carrying invalid UTF-8 in a VARIANT string. **RULED 2026-12-03: accepted.** NVARCHAR stays armed for ASCII needles, and the page search's NVARCHAR contract is valid UTF-8.

**Extends:** [PARQUET_PAGE_SEARCH_DESIGN.md](PARQUET_PAGE_SEARCH_DESIGN.md) (RULED 2026-10-06), whose §6 and §10 left case-insensitive search out.
**Origin:** #594 SVE2 instruction-first work. SVE2 `MATCH` beat the same algorithm in NEON by 1.5–1.7× on cache-resident real ClickBench pages (§8).

## 0. Headline

`col ILIKE '%x%'` gets the same treatment `col LIKE '%x%'` already has:

- One SIMD pass over a decompressed PLAIN page or dictionary page.
- Rows with no hit are dropped before any value is copied, interned or slotted.

The page search's inner loop gains a case-insensitive form. Each anchor byte is tested against the byte set {lower, UPPER}:
- **SVE2 wheel:** one `MATCH` per 16 bytes.
- **NEON and AVX2:** two compares and an OR.

The same primitive also replaces the scalar O(n·m) loop that evaluates ASCII ILIKE per value today, so non-parquet sources gain too.

## 1. What happens today

- **Rewrite:** `ILIKE '%x%'` becomes `IInStr` (`predicate_rewriter.py:100`), which calls `draken_contains` with bit1 (case-insensitive) set.
- **Per-value matcher:** `fk_contains_hit` (`function_kernels.cpp:1433`).
  - VARCHAR and VARBINARY: a scalar loop that ASCII-folds both sides at every offset, `for s0 … while fold(hay[s0+k]) == fold(ndl[k])`. There is no SIMD and no skip; it is O(n·m) per value.
  - NVARCHAR: `draken_utf8ci::contains`, which folds each codepoint (`utf8_ci_match.h`).
- **Page search:** not armed. `_try_extract_str_func` (`predicates.py:266`) extracts only `InStr`/`NotInStr` and documents why: "Case-insensitive `_CI_*` / `IInStr` variants need case folding and are intentionally not extracted here."
  - So an ILIKE scan decodes, interns and slots every value, then runs the scalar loop over each.
- **Dictionary chunks:** `draken_contains` evaluates once per distinct slot, which is the §11 compressed fast path. But no dictionary skip and no per-entry page filter run for ILIKE.

## 2. Semantics: when a byte search is exact

The page search is **pruning only**, under the original design's ruled D1(a): pass 1 or the ExprFilter re-checks every survivor. So a false positive costs time, but a **false negative is a wrong answer**. The rule below makes the search exact, not just a superset, wherever it is armed.

The fold `draken_contains` applies depends on the subject's planned type:

| subject type | the kernel's fold | page-search fold | armed? |
|---|---|---|---|
| VARCHAR, VARBINARY | ASCII: A–Z → a–z | ASCII fold, on bytes | **yes**, exact |
| NVARCHAR, needle all ASCII | Unicode simple case fold, per codepoint | ASCII fold, on bytes | **yes**, exact (argument below) |
| NVARCHAR, needle with a non-ASCII byte | Unicode simple case fold | — | **no**, declined (D3) |

**Why ASCII folding is exact for an NVARCHAR column when the needle is ASCII:**
- `draken_utf8ci::fold` (`utf8_ci_match.h`) never folds a non-ASCII letter to an ASCII one. Two letters have an ASCII lowercase, U+0130 (`i`) and U+212A, the Kelvin sign (`k`); the fold leaves both alone for this reason (ruled 2026-12-30). Other folds may change the byte width.
- So a multi-byte codepoint never folds to a 1-byte (ASCII) one, and an ASCII codepoint folds to ASCII.
- A folded-codepoint match of an all-ASCII needle therefore covers only ASCII bytes of the haystack. On those bytes the Unicode fold equals the ASCII fold, and UTF-8 continuation and lead bytes (≥ 0x80) can never equal an ASCII needle byte.
- Stage 1 turns this into a test: an exhaustive sweep over every codepoint asserting `cp < 0x80 ⇔ lwr(cp) < 0x80`, and that `lwr` on ASCII equals `ascii_lower`. A future change to the lowercase table that breaks either property fails the build; it can't silently produce wrong answers.

**Valid UTF-8 is assumed** (ruled 2026-12-03). On malformed bytes the kernel's decoder can produce an ASCII codepoint the bytes don't contain; see Status.

**Declining is always safe.** An unarmed column decodes exactly as it does today.

## 3. The primitive

`draken/simd/simd_find.h` gains the case-insensitive form of the existing two-anchor search. The existing loop becomes a template, so there is one loop structure and not a copy (CLAUDE.md §3: specialise, don't duplicate):

```
template <bool CI> size_t _simd_pair_find(hay, hay_len, pat, pat_len, a, b);
size_t simd_find_ci_pair(hay, hay_len, pat_lower, pat_len, a, b);   // pat_lower pre-folded
void   simd_pick_pair_ci(sample, sample_len, pat_lower, pat_len, &a, &b);
```

- **Candidate filter:** offset `i` is a candidate when `fold(hay[i+a]) == pat[a]` and `fold(hay[i+b]) == pat[b]`. Each anchor tests against {lo, UP}; for a non-letter, lo == UP.
  - **SVE2 wheel** (`__ARM_FEATURE_SVE2 && __ARM_FEATURE_SVE_BITS == 128`, static, compile-time, as ruled): `svmatch_u8` against a 16-byte {lo, UP} set. The second anchor's `MATCH` is governed by the first's predicate (a fused AND), and the any-candidate test is a flag-setting `ptest`. 64 bytes per step, as today.
  - **NEON:** `(cmeq lo | cmeq UP)` per anchor, AND, `umaxv` reduce, then the nibble mask. The same 64-byte structure as the case-sensitive loop.
  - **AVX2:** `(cmpeq lo | cmpeq UP)` per anchor, then `movemask`.
- **Verify:** ASCII-fold compare of the candidate window against `pat_lower`.
- **Anchor choice:** `simd_pick_pair_ci` scores each needle position by `hist[lo] + hist[UP]` over the 16 KiB sample.
- **Leftmost occurrence:** the contract is unchanged, so `page_search.hpp`'s value walk is reused as is.

`simd_find_cs_pair` keeps its NEON body on the SVE2 wheel. SVE predicated compares were only 1.1–1.25× on case-sensitive search (§8), so this design leaves it alone.

## 4. Consumers

**4a. Per-value kernel** (`fk_contains_hit`, VARCHAR/VARBINARY case-insensitive branch):
- The scalar O(n·m) loop becomes `simd_find_ci_pair(..., 0, nlen-1) != SIZE_MAX`, with first+last anchors. A single value is too short to be worth a histogram.
- Results are bit-identical; only the speed changes.
- Covers every source, not just parquet: dictionary slots on the §11 fast path, IPC and JSONL scans, and computed columns.

**4b. Page search** (`page_search.hpp`, `decode_column.cpp`):
- `mark_values_containing` becomes `template <bool CI>`; the region walk is unchanged.
- Armed through the same `ValuePredicate` as kinds 4 and 5, carrying a CI marker (D2). Everything the case-sensitive search does, the case-insensitive one does unchanged:
  - PLAIN data pages (§3 of the original design);
  - per-entry dictionary filtering (§4);
  - the dictionary skip, which replaces today's nothing for ILIKE;
  - worker integration (§5).

## 5. Plumbing

| layer | change |
|---|---|
| `predicates.py` `_try_extract_str_func` | Also accept `IInStr` / `NotIInStr`. Fold the needle with ASCII rules and return it with a CI marker. Decline when the subject column is NVARCHAR and the needle has a byte ≥ 0x80. |
| `pool_reader.pyx` `_flatten_value_predicates_exact` | Map the CI marker onto the predicate (D2). |
| `decode.hpp` `ValuePredicate` | Add a `bool ci` field (D2 option a). This is a C++ struct, not the frozen DrakenVector ABI. |
| `decode_column.cpp` arming and kind 4/5 sites | Pass `ci` to `mark_values_containing<CI>`. No other branching. |
| `fk_contains_hit` | Calls the primitive (4a). |
| planner selectivity, rewrite, binder | None. `IInStr` already exists end to end. |

The subject type comes from `schema_column.type` at extraction, which is planning, in Python. Rugo never needs to know about NVARCHAR, and the decoder stays type-blind.

## 6. Decisions for the architect

- **D1 — Consumers.** Either (a) page search only, or (b) page search plus the per-value kernel (4a). **Recommend (b).** It's the same primitive, 4a is the case most likely to move a real interactive ILIKE (a computed or non-parquet column), and it deletes an O(n·m) scalar loop.
- **D2 — Encoding.** Either (a) a `ci` flag on kinds 4 and 5, or (b) new kinds 8 and 9. **Recommend (a).** Every kind 4/5 site then takes the flag instead of growing a parallel branch, and the only behavioural difference is which finder runs.
- **D3 — NVARCHAR with a non-ASCII needle.** Either decline (v1), or verify with a Unicode fold inside the page search. **Recommend declining.** It is exact and simple, and the kernel still answers the query. Folding non-ASCII needles is a follow-on, for when a workload asks for it.
- **D4 — NOT ILIKE in v1** (kind 5 + ci). **Recommend yes.** It is the same mechanism with the opposite polarity, exactly as NOT LIKE was ruled.
- **D5 — SVE2 `MATCH` in the GAR wheel only, compile-time.** This follows the 12-02 ruling (no runtime dispatch). The PyPI aarch64 wheel gets the NEON form. Recorded here for confirmation, not as a new question.
- **D6 — Workload evidence.** ClickBench has no ILIKE query, so the end-to-end A/B needs one. Options:
  - (i) ILIKE variants of canon Q21–Q23 (`URL ILIKE '%google%'` etc.), as a benchmark only;
  - (ii) count ILIKE in fleet query telemetry to see whether interactive users write it;
  - (iii) both.

  **Recommend (iii).** (i) proves the mechanism, and (ii) says whether it is worth anything.

## 7. Delivery

**Stage 0 — baseline. Needs your go-ahead to benchmark.**
- Kernel microbenchmark of the **real** `fk_contains_hit` case-insensitive path against `simd_find_ci_pair`, on the URL and Title samples, on the Mac (NEON) and on n4a (SVE2 and NEON).
- §8's "shipped" figures came from `volnitsky_contains_ci`, a function with no callers that has since been deleted, so the real per-value baseline is unmeasured. It is probably slower still, being scalar O(n·m) with no first-byte skip.
- Canon ILIKE-variant query baselines, with the D6 telemetry count if (ii) or (iii) is chosen.

**Stage 1 — primitive.**
- `_simd_pair_find<CI>`, `simd_find_ci_pair` and `simd_pick_pair_ci`.
- Extend `draken/simd/simd_find_test.cpp` with: a byte oracle; mixed-case haystacks; non-letter anchors; needles at the region edges; overlapping occurrences; and every byte value 0–255 in the haystack, including 0x80–0xFF next to letters.
- Mutation-check by dropping the UPPER compare from one anchor; the tests must fail.
- Add the exhaustive Unicode width-and-ASCII sweep from §2.
- Build the NEON and SVE2 forms. The SVE2 test runs on n4a, the same way the BDEP kernel was checked.

**Stage 2 — kernel consumer (4a).** Results identical across the existing ILIKE slt and shapes suites, plus one new slt covering the VARCHAR, NVARCHAR and VARBINARY subjects.

**Stage 3 — page search (4b) and plumbing (§5).**
- Extend `test_page_search.py`'s per-value oracle grid with CI cases, including NVARCHAR with ASCII needles and the D3 declines.
- Results identical with the search armed and unarmed on the D6 queries.

**Stage 4 — interleaved ABBA ablation**, on the Mac and on n4a (GAR SVE2 wheel), using the D6(i) queries, a no-prune canary (`URL ILIKE '%http%'`) and a string-free control. The ablation switch exists only for the measurement and is deleted with the verdict. As with the original page search, a canary regression goes to the architect; it doesn't get a gate.

## 8. Evidence so far (microbenchmarks, 2026-12-03)

Setup:
- n4a (Neoverse N3), one thread, GCC 14.2, GAR flags (`-march=armv9-a+aes+sve2-bitperm -msve-vector-bits=128`).
- The first 1M URL and Title values of ClickBench `hits`.
- Each page is searched once to warm it, then timed over 5 passes; best of 3 sweeps, two independent runs.
- Every arm marked identical values. Figures in GB/s of page bytes.

| page | column / needle | NEON CI pair | SVE2 MATCH CI pair | ratio |
|---|---|---|---|---|
| 256 KiB | Title `google` | 8.2 | 12.4 | 0.66 |
| 256 KiB | URL `google` | 8.3 | 12.8 | 0.65 |
| 1 MiB | Title `google` | 8.4–8.5 | 12.8–13.5 | 0.62–0.66 |
| 1 MiB | URL `google` | 8.9 | 14.6–14.7 | 0.61 |
| 1 MiB | Title `yandex` | 9.4–9.5 | 16.1 | 0.59 |

- **64 KiB pages:** every arm, case-sensitive included, ran at about 5 GB/s. The likely cause is `simd_pick_pair`'s 16 KiB scalar histogram per region costing as much as the search; it has not been measured separately. That is a separate, scalar question for the page search as a whole, and it is not in this design.
- **For contrast, case-sensitive search:** SVE predicated compares against shipped NEON were only 0.80–0.89 warm, below the 2× gate. That is why §3 leaves the case-sensitive loop alone.

## 8a. Stage 0 results (2026-12-03)

**Fleet telemetry (D6 ii).**
- Scanned `sql_text` of every job in Firestore database `jobs`, collection `jobs`: 15,714 jobs, created 2026-11-22 to 2026-12-03, which is all the collection holds (`purge_at` retention). 3,764 of them are maintenance statements.
- 2 jobs use ILIKE, and neither is the `'%x%'` shape this design covers.
- For comparison: 28 jobs use LIKE, 14 of those occurrences infix, and 5 use NOT LIKE.

**Per-value kernel (D1 4a).**
- The real `fk_contains_hit` ASCII case-insensitive branch, copied verbatim, against the proposed per-value case-insensitive pair find, first+last anchors.
- 1M real values, one thread, two runs, all verdicts identical. ns per value:

| machine | Title `google` | URL `google` | Title `a` (298k hits) | proposed ÷ shipped |
|---|---|---|---|---|
| Mac M5, shipped | 73.6 | 55.5–56.0 | 58.0–58.1 | |
| Mac M5, NEON proposed | 10.1–10.2 | 12.1–12.2 | 10.3–10.4 | 0.14–0.22 |
| n4a, shipped | 182.4 | 131.7 | 143.9 | |
| n4a, NEON proposed | 21.2–21.3 | 21.3–21.4 | 20.1–20.7 | 0.12–0.16 |
| n4a, SVE2 `MATCH` proposed | 30.3–30.4 | 31.0 | 30.3 | 0.17–0.24 |

- Per value, `MATCH` was **slower** than NEON. That is confounded: the bench builds the 16-byte {lo, UP} sets on every call, whereas NEON's `vdupq` is nearly free. Values are 80–120 bytes, so most of the work lands in the 16-byte loop and the tail.
- The shipped primitive would build the sets once per needle. Until a hoisted-set run says otherwise, the per-value path should use the NEON/AVX2 form on every wheel.

**Queries (D6 i).**
- Canon split (`scratch.hits`), Mac, one process per query, warm-up + 5 runs, `KVSTORE_LOCATION` unset:

| query | LIKE min / median ms | ILIKE min / median ms | ILIKE ÷ LIKE |
|---|---|---|---|
| Q21 `COUNT(*) WHERE URL ? '%google%'` | 72.5 / 74.9 | 516.2 / 531.5 | 7.1× |
| Q22 | 91.4 / 92.8 | 571.3 / 577.7 | 6.2× |
| Q23 | 113.9 / 114.8 | 967.6 / 1052.0 | 8.5× |

- ILIKE gets none of the page search, the dictionary skip, or the SIMD kernel, which is why it is 6–9× slower.
- Q21's count is 15,911 under LIKE and 32,196 under ILIKE.

**After Stage 2 (per-value swap only), 2026-12-03.** Same script and machine, but not interleaved with the old build; LIKE (untouched) is the drift control.

| query | LIKE min / median ms | ILIKE min / median ms | ILIKE after ÷ before (min / median) | ILIKE ÷ LIKE |
|---|---|---|---|---|
| Q21 | 75.2 / 79.6 | 364.7 / 367.3 | 0.71 / 0.69 | 4.8× |
| Q22 | 99.1 / 106.3 | 415.0 / 423.5 | 0.73 / 0.73 | 4.2× |
| Q23 | 117.5 / 117.9 | 724.1 / 737.0 | 0.75 / 0.70 | 6.2× |

- The LIKE control ran 3–8% slower than in Stage 0, so the ILIKE gain is, if anything, understated. Q21's ILIKE count is unchanged at 32,196.
- The kernel was ~150 ms of Q21's 516 ms. The remaining 4–6× gap to LIKE is decode, intern and slot work on every value, which only the page search (4b) and the dictionary skip remove.

**After Stage 3 (page search armed), 2026-12-03.**
- Armed vs unarmed, where unarmed means the extractor declines `IInStr`, i.e. the Stage 2 plan.
- One process per arm, A B B A per query, warm-up + 5 runs, min ms.
- Results compared in full: Q22 without its LIMIT, because `ORDER BY c DESC LIMIT 10` has ties and picks among them differently from run to run in either arm.

| query | armed | unarmed | armed ÷ unarmed | results |
|---|---|---|---|---|
| Q21 | 54.1–55.1 | 360.3–362.3 | 0.15 | identical (32,196) |
| Q22 (no LIMIT) | 72.6–77.9 | 424.4–425.3 | 0.18 | identical (1,351 groups) |
| Q23 | 125.2–134.5 | 697.5–705.4 | 0.18 | identical |

- Page search telemetry for Q21: 36,620 pages searched, 11,210 discarded whole, 16.9M dictionary entries tested.
- Same session, LIKE vs ILIKE (min ms): Q21 78.5 vs 54.6, Q22 96.9 vs 74.1, Q23 126.0 vs 130.9. ILIKE Q21/Q22 now run **faster** than LIKE. That is unexplained and not examined here.

## 8b. SVE2 `MATCH` on n4a (2026-12-03)

**Setup:**
- n4a-standard-4 (Axion, Neoverse N3, SVE2, VL128). manylinux_2_34 GCC 14.2.1, GAR flags (`-march=armv9-a+aes+sve2-bitperm -mtune=neoverse-n2 -msve-vector-bits=128`).
- The shipped code, built twice from one source:
  - MATCH: the real `simd_find.h`;
  - NEON: a copy with the `DRAKEN_FIND_SVE2_MATCH` define removed.
- Runs alternated MATCH, NEON, NEON, MATCH.
- Data: the first 1M URL and Title values of ClickBench `hits`.

**Correctness:**
- `simd_find_test` passes under both builds at -O3 (3,098,081 cases). The ASan/UBSan build could not link (`libasan` is not in the manylinux image), so the sanitized run is the Mac's.
- `objdump`: 10 `match` instructions in the MATCH builds, 0 in the NEON builds.
- Every bench line's hit array is identical across builds (FNV hash), and the page search's hits equal the per-value path's.

**Speed** (time MATCH ÷ time NEON, range over both runs of each build; the case-sensitive LIKE control is identical code in both builds):

| path | 64 KiB page | 256 KiB page | 1 MiB page | control (LIKE) |
|---|---|---|---|---|
| page search, 5 needles | 0.79–0.82 | 0.64–0.66 | 0.58–0.62 | 1.00–1.01 |
| per value, 1M values | 0.87–0.96 (no pages) | | | |

- **Per page:** the gain grows with page size, matching §8 (1.5–1.7× at 256 KiB–1 MiB). At 64 KiB every arm, LIKE included, runs at about 5 GB/s; that is the still-unmeasured 16 KiB anchor histogram (§8).
- **Per value:** MATCH now wins too, at 0.87–0.96. §8a's per-value loss came from building the sets per call, and the single `svdup` removes it.
- **Kept** (2026-12-03): 1.25–1.7× per page and 1.05–1.15× per value, exact, compile-time GAR-only. The fleet ILIKE share is small (2 jobs in 11 days, §8a); that is a reason not to prioritise ILIKE work, not a reason to drop a finished win.
- On n4a a 1 MiB case-insensitive page now runs at 13.5–16.2 GB/s, level with or above the case-sensitive LIKE search (13.7 GB/s).

## 8c. Stage 4: interleaved ABBA (2026-12-03)

**Setup:**
- Arms: armed (Stage 3) vs unarmed. Unarmed means the extractor declines `IInStr`/`NotIInStr`, which is the Stage 2 plan. That is done in-process, so **no switch was added to the engine** and none needs deleting.
- One process per (query, arm), warm-up + 5 runs, min ms; 3 rounds of A B B A per query.
- Queries:
  - Q21i, Q23i: the D6(i) ILIKE variants;
  - Q22i: Q22 without its tied LIMIT;
  - canary: `URL ILIKE '%http%'`, where nearly every row matches;
  - control: string-free, `RegionID, COUNT(DISTINCT UserID)`.
- Results compared across arms by a hash of the sorted rows: identical for every query on both machines.
- **Mac:** M5, canon split, local build. Page search counters confirm armed searched and unarmed did not.
- **n4a:** GAR SVE2 wheel (LTO), canon-single. The wheel's `draken_native`, `rugo_native` and `pool_reader` each carry 10 `match` instructions.
  - The page-search counters read 0 in both arms here. `rugo_native` and `pool_reader` each export their own copy, so the getter likely cannot see `pool_reader`'s; that cause is unverified.
  - The 2.6× timing gap shows the arms differ.

| query | Mac armed / unarmed ms | Mac ratio (per round) | n4a armed / unarmed ms | n4a ratio (per round) |
|---|---|---|---|---|
| Q21i | 52.6 / 355.3 | 0.15 (0.147–0.156) | 770 / 2009 | 0.38 (0.384–0.394) |
| Q22i | 75.4 / 416.4 | 0.18 (0.178–0.183) | 1027 / 2575 | 0.40 (0.397–0.410) |
| Q23i | 133.1 / 702.8 | 0.19 (0.183–0.190) | 1912 / 5410 | 0.35 (0.346–0.360) |
| canary | 404.1 / 360.9 | **1.12** (1.113–1.124) | 2800 / 1694 | **1.65** (1.624–1.669) |
| control | 117.7 / 117.5 | 1.00 (0.993–1.006) | 601 / 584 | 1.03 (1.020–1.030) |

- **Canary:** when nearly every value matches, the search prunes nothing. It does one search per value, then the filter re-checks every survivor.
  - For comparison, LIKE's `'%http%'` canary was +6.4% on the Mac and was accepted on 2026-10-06 (PARQUET_PAGE_SEARCH_DESIGN.md).
  - The n4a LIKE canary is measured in the next bullet: none of n4a's cost is specific to case-insensitive search.
- **LIKE vs ILIKE canary, same session (2026-12-03).** Same protocol, 3× ABBA; unarmed declines `InStr`/`NotInStr` too, so the page search is off for both. Results are identical across arms.

  | canary | Mac ratio (per round) | n4a ratio (per round) |
  |---|---|---|
  | `URL LIKE '%http%'` | 1.10 (1.062–1.145) | **1.53** (1.531–1.553) |
  | `URL ILIKE '%http%'` | 1.11 (1.002–1.116) | 1.49 (1.483–1.515) |
  | control | 1.01 | 1.00 |

  - **The canary cost belongs to the page search, not to case-insensitive search:** ILIKE costs the same as LIKE on both machines.
  - **n4a's high-match cost is large:** +50% on the production architecture, against the Mac's +10%.
  - The 2026-10-06 LIKE ruling accepted +6.4%, measured on the Mac only. On the Mac that cost is now about +10%.
  - n4a's ILIKE canary read 1.65 in the first Stage 4 run and 1.49 here, on a different VM.
- **n4a vs Mac:** the gain is smaller on n4a (0.35–0.40 vs 0.15–0.19). The data layout also differs (canon-single, one file, vs the split) and the host has 4 vCPU; neither has been separated out.
- **Canary anatomy, Mac, 2026-12-03** (page headers + one armed run per file on the local build; no timing). The two files are the same shape, so the data layout does NOT explain n4a's larger canary cost:

  | | split (Mac's) | single (n4a's) |
  |---|---|---|
  | URL data pages PLAIN | 76% | 80.5% |
  | rows failing `'%http%'` | 67,778 (67,763 are `''`) | same |
  | pages searched / discarded / kept whole | 7,199 / 0 / 0 | 7,385 / 0 / 0 |
  | pages holding ≥1 failing row (→ selective decode) | 31.2% | 31.5% |
  | values on those pages | 47.5% | 46.7% |

  What the armed canary pays over unarmed, from the code: one find call per value (100M; the search restarts after every hit), and on ~47% of values the selective PLAIN decode, which copies value by value instead of taking the whole-page arena append (`decode_column.cpp`, the zero-copy path requires `page_vsel == nullptr`). Which of the two dominates on n4a is unmeasured (needs a profile).
- **n4a canary profile, 2026-12-03** (GAR SVE2 LTO wheel with debug info, canon-single, one process per arm, `perf record -F 999`; cycles = event count × share). Under perf: ILIKE canary 2572 vs 1691 ms (1.52×), LIKE 2408 vs 1530 ms (1.57×); results identical.

  | Gcycles | armed | unarmed | Δ |
  |---|---|---|---|
  | total | 215.8 | 139.4 | **+76.4** |
  | string interning (`InternByteArrayToDictionary` inlined, `memcmp`, `StringInternTable::resize_to`) | ≥82 | 0 | **≈ +82** |
  | page search (`mark_values_containing<true>` + anchor pick) | 21 | 0 | +21 |
  | filter (`fk_contains_hit` + `draken_contains`) | 14 | 35 | −21 |
  | dense PLAIN offsets + `memcpy` | ~20 | ~34 | −14 |

  **The cost is not the search; it is a decode-mode switch.** Arming the search turns on `sel_mode` (`decode_column.cpp`, `sel_mode = (row_mask != nullptr || search_on) && …`), and `sel_mode` turns off `rle_path`. In a foreign file's URL chunk that starts dictionary-encoded and falls back to PLAIN (every chunk here), the two paths then leave dictionary mode differently:
  - unarmed (`rle_path`): Route C materialises the dictionary prefix to dense at the first PLAIN page, and the PLAIN pages take the zero-copy arena path;
  - armed (`sel_mode`): dictionary mode survives to the PLAIN page, so the 2026-08-13 foreign-file re-derive runs and every PLAIN value of the chunk is hashed and interned into the unified dictionary.

  The interning makes the filter cheaper (it runs per distinct value), but on N3 interning costs about four times what it saves. The same switch applies to any masked decode (`row_mask`), not only the page search. The 2026-08-13 re-derive was measured on the Mac only, where it was a win.

## 9. Not in this design

- Unicode-folded page search for non-ASCII needles (D3).
- Case-insensitive prefix and suffix (`_CI_STARTS_WITH` / `_CI_ENDS_WITH`) on raw pages: the original design's D4 follow-on, with a different inner loop.
- Fused multi-needle ILIKE ANY. `draken_like_any` already compiles an automaton per value; a page-level form is separate work.
- The 64 KiB-page anchor-pick cost (§8).
