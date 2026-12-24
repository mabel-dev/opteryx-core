# Join work list

2026-12-24. Everything from the JOIN review of 2026-12-22, plus what was found while fixing it.
`R1`-`R13` are the review's own recommendation numbers. "Checked" means read in main on
2026-12-24; "review" means the claim is the review's and has not been checked.

Rules: every finding gets an entry when it is found; an entry closes only when its "Done when"
is met; entries marked **RULING** wait for the architect.

## Sign-off

- [ ] **J1. Sign off the join fixes.** `make q`, `make slt` and `make ci` have not passed on main
  with them. The run on 2026-12-22 was stopped and left no results.
  *Done when:* all three pass on one build of main, or each failure has an entry.

## Defects

- [ ] **J2. Build row ids wrap past 2^32-1 rows (R8). RULING.** `total_rows` and row ids are
  `uint32` with no check, and `kNoBuildRow` is `UINT32_MAX`: a larger build gives wrong answers
  silently. Checked. Proposed: raise in `combine`, before the wrap; widening is separate work.
  *Done when:* an oversized build raises, with a test that does not need 4 billion rows.
- [ ] **J3. Wide-key hash memory is half counted (R3).** `hashes_charge` uses `sizeof(uint64_t)`
  when the key is a 16-byte `KeyId128`. Memory accounting only, not answers. Checked.
  *Done when:* the charge uses the key's own size, and a test covers a string-key build.
- [ ] **J4. Comments describe the deleted key encoding (R4).** `native_join2.hpp` header and radix
  comment, `_compile_join` docstring. Checked.
  *Done when:* they describe 64-bit and 128-bit key ids.
- [ ] **J5. The join catalog names an operator that does not exist (R5).** `NonEquiJoinNode`, in
  `reference/joins_catalog.py`; `joins.json` is generated from it. Checked: no other reference.
  The review lists more dead names there (`CrossJoinNode`, `DrakenInnerJoinNode`, `OuterJoinNode`,
  `FilterJoinNode`); check each.
  *Done when:* every `physical_node` is one the planner registers, and a test enforces it.

## Rulings

- [ ] **J6. Integer keys match on a 64-bit hash alone (R9). RULING.** Two different integers can
  match. The review puts the chance of any collision near 0.06% at 150M distinct keys and 3% at 1B.
  *Done when:* the risk is accepted in writing, or a verify step is designed.
- [ ] **J7. ASOF ties with no stored position. RULING.** Ties are arbitrary, without warning, when
  the right side is a join, aggregate, UNION, sort, reused CTE, `READ_PARQUET()` or non-parquet.
  *Done when:* it is documented as unspecified, refused, or given a rule.
- [ ] **J8. Joins cannot spill (R7). RULING.** A build that does not fit in memory has no way out.
  Checked. Interacts with J2.
  *Done when:* it is scheduled with a design, or declined.

## Measure first

- [ ] **J9. Band join with the banded column on the larger leg (R10).** Declined today; counted by
  `optimization_band_join_declined_probe_side`. Checked.
  *Done when:* the counter has been read on the real workload and inversion is built or dropped.
- [ ] **J10. ASOF and band build their index serially, under a lock.** Checked.
  *Done when:* 1 against 8 workers is measured on a large build and the port to the CSR is built or
  dropped.
- [ ] **J11. `_LEFT_OUTER_SWAP_RATIO = 4.0` is unmeasured between 3x and 10x (R11).** Checked.
  *Done when:* 3x, 4x, 6x and 10x are timed at 1 and 16 workers and the constant follows the data.
- [ ] **J12. The radix threshold is unmeasured on x86.** Checked.
  *Done when:* 64k, 128k and 1M are timed on the i5 (TPC-H SF1 and SF10, JOB).
- [ ] **J13. Repeated probe keys are looked up once per row (R12).** Review.
  *Done when:* a microbench shows whether one lookup per distinct key wins. Building it needs
  agreement under section 11 of the engineering contract.
- [ ] **J14. Other non-equality joins compare every pair of rows (R13).** Review.
  *Done when:* a real query needs it and a design is agreed; otherwise declined.

## Not yet checked

- [ ] **J15. Check the review's planner, estimator and empty-build claims.** Two could matter: an
  unresolved payload type falls back to VARCHAR on an empty build, and the null-aware anti-join
  estimate ignores an unknown null fraction.
  *Done when:* each claim is confirmed with its own entry, or struck out.

## Done, awaiting J1

- [x] **ASOF ties (R1):** the last stored row wins. `tests/sql/test_asof_ties.py`
- [x] **Band equality keys are coerced (R2).** `tests/sql/test_band_join_execution.py`
- [x] **ASOF and band inside `WITH RECURSIVE` (R6).** `tests/sql/test_recursive_cte.py`
- [x] **Decimal keys of different scales.** `tests/sql/test_join_decimal_key_scales.py`
- [x] **ASOF on computed and decimal match columns.** `tests/sql/test_asof_mixed_types.py`
- [x] **Timestamp keys of different units; DATE is midnight.** `tests/sql/test_join_timestamp_units.py`
