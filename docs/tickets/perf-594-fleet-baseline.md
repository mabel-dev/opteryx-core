# #594 — Fleet node performance baseline (n4a / Axion)

Draft for mabel-dev/opteryx.app#594. Measured 2026-12-02 on `n4a-standard-4` spot (us-east1-b), created from
template `worker-fleet-v14`, running the production worker image (`opteryx-worker:fleet`) with ONLY the
`opteryx_core` wheel swapped, in the production container shape (`--init --memory 14.5g --network host`,
`/var/cache/opteryx:/cache`). Identity/session built exactly as `worker.py` does. Billing off.

## Workload

Picked from the normal weeks (2–22 Nov; the last week was atypical): 36.4 busy hours in 3 weeks, of which
OPTIMIZE is the bulk (interactive pool 70% OPTIMIZE FINAL on test tables; background pool OPTIMIZE + ingest tasks).

| entry | what | warm-ups/runs |
|---|---|---|
| R2 | `COUNT(*), project FROM opteryx.test.pypi_large GROUP BY ALL` | 1/2 |
| R3 | TPC-H Q8, `samples.tpch_sf10` | 1/5 |
| R4 | `common_crawl_one_crawl WHERE url LIKE '%opteryx%' LIMIT 50` | 1/2 |
| R5 | `pypi_large WHERE project = 'rugo'` | 3/20 |
| R6 | `time_bucket` count on `pypi_large`, one project | 3/10 |
| R7/R8 | cricket aggregates (demo workspace) | 3/20 |
| W1 | `OPTIMIZE ... FINAL` on a CLONE of `opteryx.test.pypi`, rolled back before every run | 1/2 |
| W2 | `OPTIMIZE` on a CLONE of `common_crawl_one_crawl`, rolled back before every run | 1/3 |
| I1/I2 | audit / billing ingest reads from `opteryx.ops.stdout_log` (pinned version) | 2/10 |

Method: ABBA blocks, each block a fresh container (one worker-shaped process: warm-ups then timed runs).
Noise floor: same-arm blocks differ by up to ~9%; the same image ~1 h apart drifted ~5% on W2. A result counts
only if every block of one arm beats every block of the other. Row counts were identical across all arms.

## 1. Compiler A/B

Arms: **base** (PyPI flags: `armv8-a+crc+aes`, `-mtune=generic`), **sve2** (`OPTERYX_TARGET_SVE2`:
`armv9-a+aes`, `-mtune=neoverse-n2`, `-msve-vector-bits=128`), **sve2pgo** (sve2 + PGO). All LTO, built with the
release `dev/build-wheels.sh` in `manylinux_2_34_aarch64`. The SVE2 knob moves: 0 vs 87,800 SVE instructions
in the wheel (PGO wheel: 22,623; cold code is built for size).

| entry | base | sve2 | sve2/base | sve2pgo/sve2 |
|---|---|---|---|---|
| R2 pypi GROUP BY | 31.3 s | 27.9 s | **0.89** | **0.93** |
| R3 TPC-H Q8 (warm) | 0.54 s | 0.56 s | noise | noise |
| R4 cc LIKE | 5.52 s | 5.22 s | noise | noise |
| R5 pypi point | 5.21 s | 5.16 s | noise | **0.90** |
| R6 pypi time_bucket | 4.46 s | 4.40 s | noise | **0.88** |
| R7/R8 cricket | 38/31 ms | 38/32 ms | noise | noise |
| W1 OPTIMIZE pypi FINAL | 19.0 s | 19.1 s | flat | flat |
| W2 OPTIMIZE cc | 18.4 s | 19.4 s | 1.05, inside drift | 1.03, inside drift |
| I1/I2 ingest reads | 47/69 ms | 49/72 ms | flat | flat |

- SVE2 alone: one clear win (R2, 11%), everything else flat. It does not move OPTIMIZE, which is most of the fleet's time.
- PGO on top: 7–12% on scans/aggregations. Caveat: R5/R6 share code paths with two training statements (different
  literals); R2 was not in training. Training was 14 production-shaped statements disjoint from the measured set
  (TPC-H Q1/3/5/6/9/18, other pypi projects, other cricket aggregates, an ERROR log read, OPTIMIZE (FINAL) of a third clone).
- PGO needs a training step in the release pipeline, and CI cannot reach production data — a CI-runnable training set
  (local TPC-H + test parquet) would have to stand in.

## 2. User vs kernel split

System-wide `perf stat` (cycles:u / cycles:k, includes softirq): R2 9.8% kernel, R4 30.7%, R5 23.0%, W1 7.4%,
W2 10.1%. Only the GCS-read-heavy entries cross the 15–20% threshold; OPTIMIZE does not.

## 3. Where the time goes (symbols build, `perf record -a`)

- **R2**: `GroupBySink::ticket_sink` 51%, RLE/bit-packed decode ~10%, `compute_row_hashes` 5%.
- **R4**: about half of all cycles move bytes — kernel network RX 33% (`copy_to_user` 9%, softirq, skb) + TLS decrypt
  (`libcrypto`) 16%; zstd decompress 21%. **The chunk cache never hits: every warm run refetches ~8 GB.**
- **R5**: footer/metadata parsing (`ParseColumnMeta`, `ParseRowGroup`, `ReadVarint`, `FileStats` dispose,
  `infer_fetch_blocks`) plus 12% `libpython` object churn (`_Py_Dealloc`, `PyUnicode_Equal`; eval loop 0.3%).
  **Chunk cache 0 hits; 925 MB refetched every warm run** although it should fit.
- **W1 OPTIMIZE**: statistics are built twice on the write path — the writer (`compute_stats`, `count_hashes`, KMV,
  sort) AND the manifest's `FileStatsAccumulator` (`add_column` 18.7%, `hash_into`, `ordinalize_string`): ~35–40% of CPU.
  `encode_column_chunk` 13%.
- **W2 OPTIMIZE cc**: zstd matchfinder 38.5% — the deliberate level 7 for string columns
  (`rugo/src/parquet/_parquet_writer.hpp` `zstd_level_for`, measured 13.7% smaller strings). A known trade-off, not a defect.

## 4. Container / Linux

seccomp `unconfined` vs default: no effect. THP `madvise` vs `always` (Debian 12 arm64 default): no effect.
Nothing to change in the container shape.

## 5. Spot replacement

Two preemptions since the fleet went live (3 Nov, 15 Nov). Preempt → serving: 60.6 s and 58.7 s
(15 Nov: GCE recreate 22 s, boot 22.5 s, unit start → `node_started` 14 s). No work lost; neither caught a statement
mid-flight, so in-flight recovery is unobserved. (30 Oct lk2x recreate was an autoheal repair, not a preemption.)

## Follow-ups (proposed tickets)

1. **Chunk cache misses on R4/R5** — 0 hits warm; R4 refetches ~8 GB/run (half its CPU is network + TLS), R5 925 MB/run.
   Biggest lever found, larger than any compiler flag.
2. **OPTIMIZE computes column statistics twice** (writer + manifest accumulator) — ~35–40% of OPTIMIZE CPU.
3. **Point-lookup metadata path** — footer parse + Python object churn in R5.
4. **GAR SVE2 wheel in release.yaml** (ruled) — the A/B shows a modest gain; wire it. PGO is a separate decision
   (needs a CI-runnable training set).
5. **Hand-written SVE2 kernels**, in order: (a) group-by ticket/probe + row hashing (R2 56%); (b) RLE/bit-packed
   decode (~10%; SVE2 BDEP/BEXT — `svebitperm` is present on the fleet); (c) zstd decompress is third-party, lower.

## Fixed along the way

`OPTERYX_ENABLE_PGO=1` never worked: generate-phase `.so` linked without libgcov (`undefined symbol
__gcov_time_profiler_counter`), and the use phase failed on `-Werror=coverage-mismatch` because Cython writes the
compile args into each generated file's header (line-only mismatch; CFG checksums matched). `build_common.py` now
passes the PGO flags to the link and adds `-Wno-error=coverage-mismatch` in the use phase.
