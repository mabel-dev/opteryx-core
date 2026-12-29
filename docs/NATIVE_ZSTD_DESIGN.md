# Our own zstd: design and plan

Status: DECODER BUILT, 2026-12-26 (§9). Faster than libzstd on all six sets on the M5 and i5, but about level on ClickBench on Axion with the workers' flags (2026-12-27). Every native reader uses it since 2026-12-28, and only the WebAssembly build links libzstd's decoder (CORE-36, CORE-37; §9, Phase 3). A 9.5-hour fuzz found no fault in the first loop. A faster one for ARM replaced it on 2026-12-27 (CORE-42); its own overnight fuzz on the i5 found no fault either, nor did one on 2026-12-29 of the decoder as changed for CORE-37. Neither covers the ARM-only parts. Gate RULED 2026-12-28: keep (CORE-34). The Axion check of the build in main (CORE-41) is skipped by the same ruling, so its Axion figures stay those timed with the option on the command line. D1-D4 RULED 2026-12-26 (§10). Work is tracked in Jira under CORE-25.

Tags: **[M]** measured, **[C]** read from the code, **[E]** estimate, not verified.

## 1. Summary

Replace `third_party/zstd` with a small implementation that does only what the
engine does. The decoder comes first and stands alone. The encoder is a separate,
later decision.

- **It is still the zstd format (RFC 8878).** Parquet, ORC, Avro and `.zst` files are
  written and read by other tools. The interface can be simplified; the bitstream can't.
- **The decoder is tractable** [E: 1,000-1,500 lines]. The format is small. The work
  is in making it fast and in making it safe on hostile input.
- **Speed is the risk.** libzstd is the fast implementation, and we know of no faster
  drop-in CPU decoder. Parity is a realistic target; a large win is not something to
  promise. Phase 2 therefore ends in a measured keep-or-delete gate.
- **The encoder is a worse deal.** It holds most of the code, and our file sizes depend
  on its match finders. Keep the vendored one until the decoder has proved itself.

## 2. What it can be worth

zstd decompression as a share of CPU, i5-8500, 2026-10-05 [M]
(`docs/ARCH_AWARE_PERFORMANCE_TEST_PLAN.md`), and what a faster decoder would save:

| Suite | zstd share | 10% less decode time | 20% less decode time |
|---|---|---|---|
| ClickBench parquet | 18.7% | 1.9% of CPU | 3.7% of CPU |
| TPC-H SF10 parquet | 37.4% | 3.7% of CPU | 7.5% of CPU |

These are CPU ceilings. Wall time moves less wherever decode is not the bottleneck.

Size, arm64 object text [M]: the decode side is 85 KB, linked into 5 extensions; the
compress side is 406 KB, linked into 4. That is about 2 MB before linking, 1.6 MB of it
encoder. Vendored source is about 35k lines, including headers and the README.

## 3. What we used before the switch

### Decode [C]

The libzstd calls each reader made; all but the WebAssembly build now call `mabel::zstd` (§9, Phase 3).

| Caller | Call | Output size | Needs |
|---|---|---|---|
| Parquet pages, `rugo/src/parquet/compression.cpp` | `ZSTD_decompressDCtx`, one context per thread | exact, from the page header | the hot path |
| Skene sections, `skene/src/encoding.cpp` | `ZSTD_decompress` | exact, from the directory | same |
| ORC chunks, `rugo/src/orc/orc_reader.cpp` | `ZSTD_decompress` | at most the block size | returns bytes produced |
| Avro blocks, `rugo/src/avro/avro_container.cpp` | `ZSTD_decompressStream` | may be unknown | growing output |
| `.zst` JSONL/CSV, `rugo/src/compression/stream_decompress.hpp` | `ZSTD_decompressStream` | unknown | bounded memory, many frames, checksum |

`ZSTD_decompress` allocates and frees a context on every call (`ZSTD_HEAPMODE` is 1),
so ORC and skene paid that per chunk or section. The new interface removes it.

### Encode [C]

| Caller | Level |
|---|---|
| Parquet writer | 4; strings 7 under `profile="storage"`, minimum match 6 on text pages over 256 KB |
| Skene `for_storage` | 7 |
| Avro writer | library default (3) |

Spill uses lz4. Levels 3-4 are mostly the "double fast" match finder and level 7 is
lazy matching; the exact strategy and parameters also depend on input size.

### What our frames contain [M]

Header census, 2026-12-26: up to the first 400 MB of one file per corpus. "Bytes per
sequence" is uncompressed bytes divided by sequence count.

| Corpus | Frames | One-block frames | Frames of 4 KB or less | Literals, % of output | Bytes per sequence |
|---|---|---|---|---|---|
| ClickBench, rugo 262k | 6,856 | 92% | 50% | 11% | 15.2 |
| ClickBench, Iceberg | 7,738 | 93% | 50% | 14% | 14.7 |
| TPC-H SF10 lineitem | 991 | 69% | 29% | 12% | 9.4 |
| TPC-H SF10 customer | 16 | 25% | 12% | 19% | 11.4 |
| ClickBench ORC (pyarrow) | 2,003 | 21% | 14% | 13% | 32.6 |
| ClickBench `.jsonl.zst` | 1 | 0% | - | unknown size | unknown size |

What this says:

1. **Matches produce 81-89% of the output**, in short copies. The profile (§9) confirms the
   sequence loop is the hot spot, but most of its time goes on decoding sequences, not on
   copying.
2. **Every parquet and ORC frame sampled declares its size and has no checksum.** Only
   the `.zst` file lacked a size and carried a checksum.
3. **Small and one-block frames are common but hold little of the data.** Weighted by
   output, whole files, first lineitem file:

   | Corpus | Output in one-block frames | Sequences in one-block frames | Output in frames of 4 KB or less |
   |---|---|---|---|
   | ClickBench, rugo 262k | 12% | 14% | 0.4% |
   | ClickBench, Iceberg | 13% | 17% | 0.3% |
   | TPC-H SF10 lineitem | 8% | 8% | under 0.1% |
   | ClickBench ORC (pyarrow) | 1.4% | 2.8% | 0.1% |

   At least 83% of the sequence work is in multi-block frames. That is the case to
   optimise. Setup cost matters for small frames, but its total is still unmeasured.
4. **Almost every block mode occurs**: raw and RLE blocks, one- and four-stream
   Huffman, reused Huffman tables, and predefined, RLE and fresh FSE tables. Only RLE
   literals and repeated FSE tables were absent. Those are legal, so foreign files can
   contain them and we implement them.

### Sequence shapes [M]

Counted 2026-12-26 with an instrumented copy of the vendored decoder. Whole files: one
ClickBench file each for rugo and Iceberg, six lineitem files, one ORC file. Shares are of
sequences unless stated.

| | ClickBench, rugo | ClickBench, Iceberg | lineitem | ORC |
|---|---|---|---|---|
| Sequences counted | 187M | 84M | 144M | 13M |
| Mean literals / match bytes | 2.1 / 11.8 | 2.1 / 11.9 | 0.9 / 8.0 | 4.0 / 28.5 |
| No literals | 58% | 61% | 46% | 57% |
| Literals of 16 or less | 98% | 98% | 99.8% | 95% |
| Match of 8 or less | 57% | 55% | 70% | 54% |
| Match of 16 or less | 86% | 85% | 99% | 76% |
| Match of 32 or less | 95% | 94% | 100% | 85% |
| Offset below 8 | 1.1% | 0.4% | 0.2% | 6.3% |
| Offset below 16 | 14.5% | 8.8% | 14.3% | 10.6% |
| Offset below 16, by match bytes | 6.3% | 3.7% | 12.5% | 5.0% |
| Match overlaps its own output | 0.9% | 0.3% | 0.0% | 8.3% |
| Offset above 32 KB | 40% | 42% | 39% | 18% |
| Offset above 256 KB | 15% | 16% | 8% | 0% |
| Sequences per compressed block, mean | 4,935 | 4,889 | 11,447 | 3,395 |
| Output in full 128 KB blocks | 83% | 81% | 88% | 93% |

Table reuse:
- No block used the repeat mode for FSE tables. Huffman reuse is rare on ClickBench
  (0.3% of rugo blocks) but is over half of lineitem's Huffman blocks.
- Every frame starts with no tables, by format. Caching built tables across frames isn't
  worthwhile: a table description matches one of the previous 256 in under 1% of rugo
  cases, 4-6% on lineitem and 16-19% on Iceberg.

What the loop should do about it:
- **Start by copying literals without testing for zero.** That test is close to a coin
  toss, so it may mispredict often. H13 measures it.
- **Offsets of 8-15 are common but already cheap.** They are 8-14% of sequences on the hot
  corpora, and the branch for them predicts well (§9).
- **Table build is spread over thousands of sequences** in the blocks that matter.
- **Lineitem is the harder test**: shorter sequences, so fixed cost per sequence dominates.

## 4. Scope

**In (decoder)**
- All block, literal and sequence modes in RFC 8878; repeat offsets.
- Concatenated and skippable frames; windowed and single-segment frames.
- Content checksum verified when present. We already vendor xxHash in
  `third_party/cyan4973`.
- Bounded-memory block-by-block decode for `.zst` text.

**Out, each a clear error and never a silent skip**
- Dictionaries: a non-zero dictionary ID is refused.
- Pre-1.0 legacy and "magicless" frames.
- Streaming windows above a fixed limit. 128 MB, libzstd's default (§10, D4).

**Not built at all:** C ABI compatibility, custom allocators, tuning parameters,
multithreading inside a frame, 32-bit or big-endian support. The one 32-bit build we ship,
rugo's WebAssembly module, keeps libzstd (D5).

## 5. Interface

Header plus one `.cpp`, C++20, no Python, no dependency on draken or rugo. It lives
in `third_party/mabel/zstd`, namespace `mabel::zstd` (§10, D2).

The contract is the header itself, `third_party/mabel/zstd/mabel_zstd.hpp`: `decompress`,
`output_bound`, `frame_info` (for Puffin's one-frame and declared-size checks), `StreamReader`, and a
`Workspace` per thread.

Why this shape:

- **One call covers parquet, skene and ORC.** Exact-size callers check
  `*produced == expected`, as they do now.
- **Avro stops streaming.** `output_bound` walks 3-byte block headers, so Avro reserves
  once and uses the same call.
- **`noexcept` and a status**, so callers keep their existing error wording and nothing
  throws in the hot path.
- **`dst_writable` is a safety requirement.** Fast copies overshoot by up to 32 bytes.
  The parquet scratch buffer can reserve that slack. The chunk-cache fill buffer has none
  today: page slots are packed together and filled in parallel, so an overshoot would
  corrupt a neighbour. That buffer is only staging (`commit` copies each body into the
  final image [C]), so its slots can be spaced 32 bytes apart. Every parquet call then has
  slack, and the exact-length tail path is left for the other callers.
- **No separate public entry point for exact-size pages.** The frame header is parsed
  once per frame, and it is the only place that says whether a checksum or dictionary is
  present, so it can't be skipped. After it, `decompress` picks an internal block loop
  compiled for "contiguous output with slack". That loop serves one block or many.

**Output buffers today** [C]:

| Buffer | Slack now | To get 32 bytes |
|---|---|---|
| Parquet scratch, one per thread | none guaranteed | reserve 32 more |
| Parquet page-cache staging, plain `malloc` | none; slots packed, no alignment | space the slots, and enlarge the buffer by 32 per page |
| ORC stream, `malloc` | later chunks are written in order, so only the last lacks it | add 32 to the total |
| Skene, encoded sections | none | add 32 to the scratch vector |
| Skene, plain sections | none; decodes straight into the column buffer | leave on the exact tail path |

Output is contiguous for a whole frame everywhere except `.zst` text, the only caller that
must stop and resume. Avro resumes today only because it grows its buffer.

## 6. Decoder design

For each compressed block:

1. **Literals.** Raw literals are referenced in place. Huffman literals decode into the
   workspace buffer (128 KB plus slack), a flat thread-local object with no pointer
   chasing in the sequence loop. Decoding them into the unused end of the output, as
   libzstd does when there is room, is measured as an alternative. Four-stream blocks decode interleaved, with one
   bounds check per batch of symbols.
2. **Tables.** FSE entries are pre-expanded to {next state, state bits, extra bits,
   base value} in 8 bytes. Predefined tables are compile-time constants. The Huffman
   table comes in single- and double-symbol forms, both measured on our literals (H9).
   Table build and sequence loop share one translation unit.
3. **Sequences.** This is the main piece of work. While input and output are both far
   from their ends, a fast loop runs with one combined check. Its shape:
   - Refill the bit buffer once per sequence, and read all three extra-bit fields and all
     three state updates from it.
   - Start the next table loads before finishing the current copy, so the two overlap.
   - Copy a fixed 16 bytes of literals and 32 of match without testing lengths; branch
     only when a sequence is longer than that. This covers 92-93% of ClickBench sequences
     and 99.8% of lineitem's.
   - A careful loop takes the final sequences, including the last one, which has no state
     update. Both loops share one definition of sequence semantics, so they can't drift.
4. **Copies.** Offsets of 16 or more use 16-byte steps. Shorter ones take a separate path:
   8-byte steps from offset 8, and a pattern-spread copy below that.
   A copy never uses a step wider than the offset.

**Where we might beat libzstd.** Each is a hypothesis to test on its own, not a claim:

| | Idea | Why it might help |
|---|---|---|
| H1 | One contiguous output, no dictionary or split-window branch | fewer checks per sequence |
| H2 | Guaranteed output slack on the scratch path | tail path almost never runs |
| ~~H3~~ | ~~Minimal frame setup~~ | **Ruled out:** frame setup is 0.1% of the time on both gate sets |
| H4 | Compiled for our known CPU floor (AVX2/BMI2, armv8/armv9) | no runtime dispatch, better inlining |
| H5 | Workspace reuse in ORC and skene | removes a context allocation per call |
| H6 | Block loop compiled for contiguous output with slack | removes literal-split and end-of-buffer cases; covers multi-block frames, not only one-block ones |
| H7 | Sequence loop shaped for short literals and short matches, overlapping decode with copy | 9-15 output bytes per sequence on the hot corpora |
| H8 | Separate careful loop for the last sequences | keeps rare cases out of the fast loop |
| H9 | Our own rule for single- or double-symbol Huffman | libzstd picks from a generic timing table |
| ~~H10~~ | **Dropped after profiling (§9).** Test for offset < 8, not < 16 | libzstd's short-offset branch is taken by 9-15% of sequences on the hot corpora; ours by about 1% or less |
| H11 | Test for match > 32, not > 16 | on ClickBench the long-match branch drops from 14-15% to 5-6%; no real change on lineitem |
| H12 | Decode a few sequences ahead of the copies | about 40% of offsets reach beyond 32 KB, past a typical x86 L1. libzstd only does this when history exceeds 16 MB |
| H13 | Branch on zero literals, against always copying 16 bytes | about half of sequences have none. The copy is one load and one store; a branch that is hard to predict may cost more, so always copying is the starting point |
| H14 | Resolve repeat and real offsets without a branch | the only common data-dependent branch left in libzstd's decode step: 17% of ClickBench and 28% of lineitem sequences reuse the last offset. Extra length bits are rare (under 5%) |

H5 is available today by giving those two callers a reused `ZSTD_DCtx`. **The gate must
compare against that**, or we would credit the new decoder with an unrelated fix.

libzstd 1.5.7 already does part of this [C]: no-dictionary paths, 32-byte overshoot,
literals decoded into the output, a last-sequence case with no state update, a choice
between single- and double-symbol Huffman, and BMI2 assembly for Huffman on x86. So H1,
H4, H8 and H9 may be worth little, and x86 Huffman is where we are most likely to lose.
**H7 is the main bet**: libzstd is limited by instruction count, and most of that is in
decoding sequences (§9, with an expected gain for each idea).
H11 only touches the copy. Copy changes alone would have to make copying 38% faster on
ClickBench, or 47% on lineitem, to reach the gate on the M5.

Independent decoders don't show an easy win either. The figures we found are
self-reported: [mzstd](https://docs.rs/crate/mzstd/0.2.6) claims a median 1.024x libzstd
1.5.7, and [structured-zstd](https://docs.rs/crate/structured-zstd/0.0.9)'s early releases
said 1.4-3.5x slower. [rust-zstd](https://github.com/physwkim/rust-zstd) claims 1.05-68x
faster, with the 68x on all-zero data. None is on our frames.

**Portability.** Plain C++ first, then NEON and AVX2 where they measure faster. RISC-V
takes the plain path. No software prefetch.

## 7. Safety

This parses untrusted bytes in the server process. libzstd has had years of public
fuzzing and ours starts at zero, which is the largest long-term cost of the project.

Required checks: every table description is validated for total probability and maximum
symbol; offsets never reach before the output start or the window; literal and match
lengths are bounded by both the remaining block and the output; bitstreams must end
exactly; block size is limited to min(window, 128 KB).

**We refuse some corrupt input that libzstd accepts.** All of it breaks the format:
- A Huffman stream that doesn't end exactly. libzstd's fast loops don't check; built with
  `HUF_FORCE_DECOMPRESS_X1` and `HUF_DISABLE_FAST_DECODE` it does, so differential tests use
  that build as the oracle.
- A block, or a compressed block's output, over min(window, 128 KB).
- A table description that runs off the end of its section.

Ours must never accept what libzstd refuses. One-shot decoding checks offsets against the start
of the output, not the window, as libzstd does. `StreamReader` refuses an
offset reaching more than a window back from the start of the current block: measuring from the
exact byte would add a test to every sequence, and the bytes in between are valid output.

**No check is dropped because the caller knows the size.** A page header comes from the
same untrusted file as the frame. A check may be moved, never removed:

| Check | When |
|---|---|
| Frame header, checksum flag, dictionary ID | once per frame |
| Block size, literal size, table validity | once per block |
| Room left in input and output | once per fast-loop iteration, covering the largest fixed copy |
| Offset within output or window; long literal or match | every sequence |

Tests:
- **Oracle.** libzstd 1.5.7, built with the settings above, for the unit tests and the
  fuzzer. Its source stays in the tree for this (D5) and is never linked into the engine.
  An upgrade means working out the known differences again.
- **Every mode.** One hand-built frame per block, literal and table mode, including the
  two our corpora never produce.
- **Real files.** Every zstd file in `testdata/`, compared byte for byte.
- **Truncation and bit flips.** Cut at every byte and flip every bit of a small set of
  frames, under ASan and UBSan.
- **Fuzzing.** Add `fuzz_zstd.cpp` to `tests/fuzzing/native`, differential against
  libzstd: both must accept with the same bytes, or both must reject.
- **Slack.** Guard bytes after `dst_writable`, checked on every test decode.

## 8. Encoder (Phase 4, not part of this commitment)

Ours to simplify, because any valid frame is acceptable: single-segment frames, content
size always written, no dictionary, no long-distance matching, no optimal parser.

- **Fast**: double-fast match finder, replacing levels 3 and 4.
- **Storage**: lazy hash-chain match finder, replacing level 7.
- Shared: Huffman and FSE table construction, and block-mode choice.

[E] 2,000-2,500 lines. The hard part is ratio: a file 3% larger is paid for on every
remote read for the life of the file. Proposed gate, against the levels we use now: total
bytes within 1% on every corpus, compression no slower, and decode of the result no
slower.

The parquet writer ships in the public `rugo` wheel, so an encoder bug means corrupt
customer files. During rollout, tests decode every written frame with libzstd.

## 9. Phases

Each phase ends in something we keep or delete. The vendored decoder stays the only one
the engine uses until Phase 3, and there is no runtime switch between the two.

**Phase 0: baseline. No new decoder code.**
- **Built 2026-12-26:** `dev/bench_zstd_frames.cpp` lifts real frames out of files
  unchanged, verifies them by size and hash, and times decoding. The sets are in
  `scratch/zstd_frames/` (not in git; 2.6 GB):

  | Set | Source, under `scratch/` | Frames | Stored MB | Raw MB |
  |---|---|---|---|---|
  | `clickbench_rugo` | `hits_rugo_262k`, first file | 26,454 | 872 | 2,668 |
  | `clickbench_iceberg` | `hits_iceberg`, one file | 11,363 | 408 | 1,210 |
  | `tpch_lineitem` | `tpch_10_rugo/lineitem`, 6 files | 5,946 | 470 | 1,352 |
  | `tpch_other` | customer, orders, part, partsupp, supplier; 6 files each | 1,526 | 291 | 1,055 |
  | `clickbench_orc` | `hits_orc`, 4 files | 8,500 | 453 | 1,751 |
  | `clickbench_jsonl` | `hits_json`, 1 file | 1 | 130 | 2,359 |

  `clickbench_rugo` and `tpch_lineitem` carry the 10% gate. The rest must not get slower.
  The JSONL frame is decoded in one shot here, so it does not test streaming.
- Keep the real mix of frame sizes, and report one-block and multi-block frames
  separately. Every later comparison uses this same set.
- Record per-corpus time, and the split between frame setup, table build, literal decode,
  sequence decode, sequence copy and checksum, on M5 and an unaffected x86. Sequence
  decode and copy are inlined together in libzstd, so that split needs instruction-level
  samples and will be approximate. The other stages are separate functions in libzstd.
- Write down the expected gain for each of H1-H14 before building any of them, then
  report expected against actual in Phase 2.
- *Stop if* those expected gains don't add up to more than the D1 gate.

**Phase 0 results, M5 Pro, 2026-12-26** [M]. libzstd 1.5.7, one thread, reused context,
mains power, best of 5 passes in each of 3 interleaved rounds. Range across rounds:

| Set | Time, ms | Speed, MB/s | Spread |
|---|---|---|---|
| `clickbench_rugo` (gate) | 1,188-1,189 | 2,244-2,247 | 0.1% |
| `tpch_lineitem` (gate) | 736-740 | 1,828-1,838 | 0.5% |
| `clickbench_iceberg` | 544-552 | 2,194-2,224 | 1.3% |
| `tpch_other` | 504-506 | 2,084-2,094 | 0.5% |
| `clickbench_orc` | 613-618 | 2,833-2,857 | 0.8% |
| `clickbench_jsonl` | 358-362 | 6,509-6,593 | 1.3% |

So the gate on this machine is **1,070 ms** for ClickBench and **662 ms** for lineitem.
Frames of 4 KB or less take 1.4% of ClickBench time.

Stage split, from program-counter samples (39,186 and 23,833) mapped to inlined source:

| Stage | ClickBench | lineitem |
|---|---|---|
| Sequence decode | 44.8% | 63.2% |
| Sequence copy | 26.6% | 21.3% |
| Sequence loop, other | 4.1% | 3.5% |
| **Sequence loop, total** | **75.5%** | **88.0%** |
| Huffman literals | 15.2% | 7.5% |
| FSE table build | 6.5% | 3.7% |
| Huffman table build | 2.3% | 0.4% |
| Frame and block setup | 0.1% | 0.1% |

The decode / copy boundary is approximate: the CPU overlaps the two, and a sample can land
on a later instruction than the one that stalled. The loop total is reliable.

What follows:
- The loop costs about 4.8 ns per sequence on ClickBench and 4.5 ns on lineitem. If all the
  gain comes from it, it must get **13% faster on ClickBench and 11% on lineitem**.
- Huffman and table build together are 24% of ClickBench but 12% of lineitem, so work there
  can't carry the lineitem gate.

**Phase 0 results, i5-8500, 2026-12-26** [M]. g++ with production flags, one pinned core,
idle machine, best of 5 passes in 3 interleaved rounds:

| Build of libzstd 1.5.7 | ClickBench, ms | lineitem, ms |
|---|---|---|
| Production flags | 3,599-3,604 | 2,307-2,311 |
| Same, branches padded to avoid the Skylake erratum | 3,092-3,099 | 1,971-1,993 |

The erratum costs this CPU 14%, more than the whole gate. **On the i5, compare padded with
padded**, or the new decoder could pass or fail on code layout alone. The x86 gate here is
2,783 ms and 1,774 ms.

Hardware counters for the padded build, whole decoder, per sequence:

| | ClickBench | lineitem |
|---|---|---|
| Cycles | 49.5 | 41.3 |
| Instructions | 161.6 | 145.3 |
| Instructions per cycle | 3.3 | 3.5 |
| Branches | 18.0 | 17.3 |
| Mispredicted branches | 0.28 | 0.12 |
| Cycles stalled on memory | 3.0 | 1.7 |
| L1 / L2 load misses | 0.52 / 0.18 | 0.39 / 0.09 |

| Share of | ClickBench cycles | ClickBench mispredicts | lineitem cycles | lineitem mispredicts |
|---|---|---|---|---|
| Sequence decode | 52% | 34% | 62% | 46% |
| Sequence copy | 27% | 52% | 26% | 13% |
| Loop, other | 5% | 3% | 5% | 36% |
| Huffman literals | 9% | 1% | 5% | 1% |
| Table build | 6% | 10% | 3% | 5% |

**Finding: on x86 libzstd is limited by how many instructions it runs**, not mainly by
mispredicts or memory. It retires over 3 instructions per cycle on a 4-wide CPU. The loop
runs about 137 instructions per sequence on both sets. The gate needs about 5 cycles saved
per sequence on ClickBench and 4 on lineitem, which at this rate is roughly 14-16 fewer
instructions, or 10-12%.

Where the mispredicts are:
- ClickBench: 46% are the "match longer than 16" test and the long-copy loop behind it.
- lineitem: 80% are the repeat-or-real offset test.
- The short-offset test is only 2-4% of mispredicts, so it is already well predicted.

**Expected gains, written before building** [E]. Share of total decode time on x86, taking
15-20 cycles per mispredict. Ceilings unless stated; they overlap and don't add up:

| | ClickBench | lineitem | Verdict |
|---|---|---|---|
| H1, H4, H6, H7: fewer instructions per sequence | 10-15% expected | 10-15% expected | **the main bet**; needs about 115 instructions in the loop, not 137 |
| H11: match test at 32 | 4-5% | under 1% | build |
| H14: branch-free offsets | 1-2% | 3-5%, less the added instructions | build |
| H12: decode ahead of copies | 6% | 4% | only if the gate is close; it adds instructions |
| H9: Huffman choice | small | small | libzstd's assembly is hard to beat |
| H10: offset test at 8 | under 1% | under 1% | **dropped**: the branch it removes is already predicted |
| H2, H8 | under 1% | under 1% | part of the loop design, not separate wins |
| H13: branch on zero literals | likely a loss | likely a loss | a new near-even branch; test last |
| H3: frame setup | 0.1% | 0.1% | ruled out |

The instruction target is the assumption that everything rests on. **Phase 1 starts by
testing it:** write only the sequence loop, count its instructions, and time it on real
blocks against libzstd's loop. If it can't get near 115, stop before writing the rest.

Not covered yet: an x86 CPU without the erratum, the ARM server CPU, all-core runs, and why
the M5 spends its time the way it does (no counters were read there).


**Loop probe results, 2026-12-26** [M]. `scratch/zstd_probe/candidate_fast.cpp` replaces
libzstd's sequence loop; libzstd still does everything else. Three interleaved rounds, one
thread, measured by a different agent from the loop's author. Change against libzstd:

| Set | i5 loop | i5 total | M5 loop | M5 total |
|---|---|---|---|---|
| `clickbench_rugo` (gate) | -28% | **-23%** | -11% | -8% |
| `tpch_lineitem` (gate) | -40% | **-37%** | -22% | -19% |
| `clickbench_iceberg` | -27% | -22% | -11% | -8% |
| `tpch_other` | -37% | -34% | -18% | -16% |
| `clickbench_orc` | -23% | -18% | -9% | -6% |
| `clickbench_jsonl` | -5% | -3% | -6% | -3% |

i5 figures are padded against padded. lineitem varied by 3.7% between rounds there.

- **Go.** The loop alone meets the D1 numbers on the i5, and no set is slower on either
  machine. This is not the gate itself: that needs the whole decoder, all cores, an x86 CPU
  without the erratum, and Axion (CORE-34).
- The loop runs 85 (ClickBench) and 72 (lineitem) instructions per sequence on the i5,
  against libzstd's 137 and a target of 115.
- **Biggest single idea:** our own table layout, where adding a sequence's three entries gives
  its total bit count and flags anything unusual, so one test replaces several.
- H14 pays on lineitem: without it the loop is 11% slower on the M5 and 8% on the i5. H11 pays
  only on ClickBench on the M5 (5%), and costs 4% on lineitem on the i5.
- **The margin on ORC and JSONL is thin.** JSONL was 20% slower on the M5 until the loop
  learned to pick a path per block, so every change is timed on all six sets.
- None of the six sets uses the "last offset minus one" repeat code. `rare.zfs`, in the probe
  folder, does; every check includes it.

**Phase 1: loop probe, then correct decoder.**
- First, the sequence-loop probe described above. **Passed.**
- Plain C++, complete format, full §7 suite. Speed is recorded but not judged.
- *Done when* it matches the oracle on everything and fuzzing is clean.
- **Written 2026-12-26:** `third_party/mabel/zstd/mabel_zstd.cpp`, 941 lines. It matches libzstd
  on all six frame sets, `rare.zfs` and the zstd frames in `testdata/`. As expected for the
  plain version it is slow: 2.9x libzstd's time on ClickBench and 2.4x on lineitem (M5) [M].
- **Phase 2 therefore needs a fast Huffman decoder as well as the fast loop.** The probe's
  totals had libzstd's Huffman code behind them.

**Phase 2: fast decoder, then the gate.**
- Build the fast loops and SIMD copies together, then ablate each one. Anything that
  doesn't pay is removed.
- Interleaved A/B against libzstd 1.5.7 with context reuse, one thread and all cores.
- *Gate:* §10, D1. If it fails, the decoder is deleted and the result recorded.

**Phase 3: switch over.**
- Order: parquet, skene, ORC, Avro, `.zst` text. One change each.
- **Only parquet matters for speed** (27 Dec). Iceberg's Avro metadata is gzip by default and
  `opteryx-iceberg` writes deflate, spill is lz4, and ORC is not a priority (Justin). The rest would switch
  only to be rid of libzstd's decoder.
- Take `third_party/zstd/decompress` out of every native extension in both wheels
  (`build_common.py`, `setup.py`). The source stays, for the WebAssembly build, the
  decoder tests and the fuzzer (D5), with a note in the folder saying so.
- Port the thread-exit leak test (`compression_thread_exit_test.cpp`) to the new
  workspace.
- *Done when* `make q`, `make slt`, `make ci` and `make check-symbols` pass, along with
  the draken, skene and rugo suites, and ClickBench and TPC-H confirm the Phase 2 result.

**Phase 3 result, 2026-12-28.**
- skene, ORC, Avro, Puffin and `.zst` text decode with `mabel::zstd`. Each has tests on corrupt and
  truncated input. rugo's WebAssembly build keeps libzstd, behind `#if defined(__wasm__)`.
- Native builds link libzstd's compressor and `common` files only. `tests/rugo/test_no_libzstd_decoder.py`
  looks for its decode names in every built extension; it was seen to fail on extensions that still held them.
  `make check-symbols` was not used: `nm -u` on macOS prints no `U` column, so it can't fail there.
- **Streaming is no longer slower [M].** M5, one 128 MB jsonbench `.zst` file (482 MB of text), reads of
  132 MB, best of 14 passes: 156.6 ms before, 138.9 ms after, libzstd 143 ms. The cost was copying: all
  output went through the window buffer, and part of it moved again when the window slid. `StreamReader` now
  decodes straight into the caller's buffer once that holds everything a match can reach.
  Not timed on the i5 or Axion, nor through a query. Fuzzed overnight since the change (below).
- **One input libzstd took is now refused:** a `.zst` frame with a window over 128 MB that declares its size
  and fits the caller's buffer in one read. libzstd skipped its window limit there. D4's limit has no exception.
- Avro has no window limit now, as it decodes in one piece; libzstd refused a window over 128 MB.
- **Linux build checked, i5, 28 Dec** (g++ 12.2, x86, decoder sha256 `c11774a573f8`): it builds, every extension
  loads with all symbols resolved at once, and no libzstd decode symbol is left. The skene, zstd and rugo tests
  that can run there pass; the others need Python packages that box lacks. The Avro fuzz corpus replays clean.
- **Overnight fuzz of this decoder, i5, 29 Dec:** 173,041,669 inputs over 9.5 hours (sha256 `c11774a573f8`),
  five workers, all ran to the end with nothing found. It covers the one-piece decoder and `StreamReader`,
  each checked against libzstd or the other. ARM-only parts were not fuzzed: the i5 is x86.
  Logs: `scratch/zstd_fast/night28/`.

**Phase 4: encoder.** Needs its own go-ahead after Phase 3. If it passes §8, the vendored
encoder is deleted. The decoder source stays (D5).

**CPU floor** [C]. x86 always has AVX2 and BMI2: we compile for it and refuse older CPUs at
import. Linux ARM always has NEON; SVE2 exists only in the separate fleet wheel, so it is
optional. RISC-V is built with the vector extension but takes the plain path here.

**Current libzstd build** [C]. 1.5.7 compiled as C++ at `-O3`. On x86 the BMI2 Huffman
assembly is on. No recorded profile splits its time by stage; that is Phase 0's job.

**Which machines decide.** M5 for ARM. On x86 the i5 is suspect: its Skylake branch
alignment problem moved this exact benchmark by 18%, so confirm on an unaffected CPU.
The Pi 5 is for correctness only.

### Phase 2 result: the fast decoder, 2026-12-26 [M]

`third_party/mabel/zstd/mabel_zstd.cpp`, 1,274 lines, sha256 `00f52e9d3da1`. Total decode time
against libzstd 1.5.7 with a reused context, best of 3 interleaved rounds:

| Set | M5 | i5, padded branches | i5, unpadded |
|---|---|---|---|
| clickbench_rugo (gate) | -21.8% | -19.9% | -30.3% |
| tpch_lineitem (gate) | -30.0% | -27.6% | -38.1% |
| clickbench_orc | -18.3% | -17.6% | -26.9% |
| clickbench_jsonl | -8.4% | -5.1% | -9.8% |
| clickbench_iceberg | -20.6% | -19.5% | -30.0% |
| tpch_other | -26.7% | -26.1% | -36.8% |

An independent rerun on the M5 agreed within about 1.5 points on every set. Axion is not measured.

- **Output slack (H1, H2) earned nothing** and was removed. Nothing is written past `dst_limit`,
  and `dst_writable` is ignored. This supersedes what §5 and §6 say about slack.
- **Also removed for not paying:** double-symbol Huffman tables (H9), 64-byte matches in the fast
  loop, and the per-block choice of loop.
- **JSONL on the i5 has the least margin.** Re-time it after any change to the sequence loop.
- **Checks:** the unit tests on both machines and in the generic build; 300,000 corrupt inputs per
  machine against libzstd and again against the plain decoder, with no unexplained difference; 62
  planted bugs, 50 caught by tests, 3 refused by the compiler, 9 survivors argued harmless; and a
  9.5-minute fuzz of 2,794,053 inputs on the i5, clean.
- **Overnight fuzz, i5, 27 Dec:** 142,785,467 inputs, no memory error, and nothing accepted that
  libzstd refuses. One worker of five stopped early on a table description that runs off its section
  (§6): libzstd takes the bit position modulo 32 and re-reads earlier bits, ours refuses. The harness
  now exempts this (27 Dec): libzstd must read the description differently when zeros follow it,
  which only an overrun can cause. The five inputs found pass, and one is in the corpus.

### Queries, before and after, 2026-12-26 [M]

M5, parquet, 8 interleaved rounds. The two builds differ only in the decoder. "First run" is a new
process for each round, with files in the page cache; "repeat" follows one untimed pass, so the
decompressed-chunk cache is warm. Medians. CPU time covers the whole process, start-up included.

| Suite | Run | Elapsed | Rounds faster | CPU |
|---|---|---|---|---|
| TPC-H SF10 | first | -1.5% | 8/8 | -1.6% |
| TPC-H SF10 | repeat | -0.2% | 6/8 | -1.0% |
| ClickBench | first | -0.3%, noise | 4/8 | -2.3%, 5/8 rounds |
| ClickBench | repeat | noise | 4/8 | noise |

Scans of long strings gain most on a first run: ClickBench Q20 -11%, Q22 -9%, Q05 -7%, Q28 -5%;
TPC-H Q08 -7%. The §2 estimate for TPC-H (about 10% of CPU) was too high for the M5: it used the
i5's October share of CPU. No queries have been timed on the i5 or Axion.

### What the sequence loop waits for, 2026-12-26 [M]

M5, one thread, median of 7 interleaved rounds, ns per sequence. "Decode only" is the loop with
every copy removed. "Split" decodes a whole block into an array, then copies from it; its output
was checked against the normal loop. `scratch/zstd_fast/split.py` and `split_bench.cpp`.

| Set | Full loop | Decode only | Split: decode + copy |
|---|---|---|---|
| clickbench_rugo | 3.57 | 3.11 (87%) | 3.21 + 1.60 = 4.81 |
| tpch_lineitem | 3.04 | 2.80 (92%) | 2.84 + 1.17 = 4.01 |
| clickbench_orc | 4.23 | 3.39 (80%) | 3.44 + 1.86 = 5.30 |
| clickbench_jsonl | 7.78 | 5.70 (73%) | 6.01 + 4.65 = 10.66 |

- **On the M5, decoding sets the pace.** Copies cost 1.17 ns alone on lineitem but add 0.24 ns to
  the loop, so the CPU has room to spare while it decodes. That points to the chain from one
  sequence to the next, not to instruction count [E]; no counters were read.
- **Decoding a whole block before copying is 25-37% slower.** A short look-ahead was not tried, but
  free copies would save at most 8-13% of the loop on the gate sets.
- Not measured on the i5 or Axion, where instruction count may matter more.

### A shorter chain in the sequence loop, 2026-12-26 [M] (in the tree since 2026-12-27)

**In the tree:** the candidate below plus the fixes from the Axion profile, sha256 `bb0169c49be3`. The fixes
are for GCC on ARM only (`MABEL_GCC_ARM`): `keep_address`, and a pragma that turns off GCC's first
scheduling pass for the file. Clang on the M5 makes the same machine code as for the candidate, so
the table below holds. On the i5, against libzstd: ClickBench parquet -15.3%, lineitem -21.1%, ORC -14.8%,
JSONL -5.5%, Iceberg -15.0%, other TPC-H -20.0%; that is up to 9% slower than the loop it replaced.
**Not yet measured:** Axion was timed with `-fno-schedule-insns` on the command line, not the pragma.

The candidate:

`scratch/zstd_fast/core42/candidate.cpp`, sha256 `7ce5cfa414fd`. Entries hold their bit counts negated
and their next state at the top, so shift counts come straight from the sums and an entry's address
is worked out before the bits arrive. Total decode time on the M5, median of 7 interleaved rounds:

| Set | Tree version vs libzstd | Candidate vs libzstd | Candidate vs tree version |
|---|---|---|---|
| clickbench_rugo | -20.7% | -24.2% | -4.5% |
| tpch_lineitem | -30.5% | -34.9% | -6.4% |
| clickbench_orc | -17.7% | -20.1% | -3.0% |
| clickbench_jsonl | -8.6% | -9.4% | -0.9%, noise |
| clickbench_iceberg | -20.9% | -24.4% | -4.5% |
| tpch_other | -26.4% | -31.5% | -6.8% |

- **Latency is the main limit on the M5, confirmed:** a dependent step added to the loop costs most of
  a cycle, an independent instruction about a tenth.
- **x86 is a risk.** With g++ the common path grows from 82 to 92 instructions and from 8 to 14 stack
  accesses. ARM (clang) goes from 70 to 69. Axion is below.
- **Slower on the i5** (27 Dec, padded branches, against the tree version): ClickBench parquet +5.9%,
  lineitem +8.4%, ORC +4.0%, JSONL +1.5%, Iceberg +5.2%, other TPC-H +7.7%. The `cand_index` layout is
  no better. It still beats libzstd there on all six sets, by 3.5% to 22%.
- **x86 does not decide this** (Justin, 27 Dec): odata is expected to leave x86 once a low cost barrier,
  about £10 a month, is crossed. So one loop for every CPU, chosen on Axion.
- **Fuzz:** 5,055,030 inputs; four workers of five stopped early on the libzstd fault above, nothing else.
- **Overnight fuzz of the loop in main, i5, 28 Dec:** 171,814,235 inputs over 9.5 hours (sha256 `bb0169c49be3`),
  five workers, all ran to the end with nothing found. The i5 is x86, so the parts compiled only for
  ARM were not fuzzed. Logs: `scratch/zstd_fast/core42/night/`.
- **Two blocks decoded at once** was dropped: its best case beat this candidate only on ORC, by 3%.

### Axion, 2026-12-27 [M]

n4a-standard-4 (Neoverse N3), g++ 14.2, one pinned core, 5 interleaved rounds, run twice. Every third
frame of each set (JSONL is one frame, whole). Output of both loops matched libzstd on all 17,932
frames in both builds. Decode time against libzstd built with the same flags, run 1 / run 2:

| Set | Tree, fleet flags | Candidate, fleet flags | Tree, floor flags | Candidate, floor flags |
|---|---|---|---|---|
| clickbench_rugo | +0.1% / +0.6% | -1.6% / -1.4% | -3.0% / -4.2% | -4.7% / -6.1% |
| tpch_lineitem | -4.2% / -4.1% | -6.9% / -6.8% | -8.7% / -9.6% | -11.9% / -13.0% |
| clickbench_orc | -3.6% / -3.6% | -5.0% / -5.0% | -8.6% / -9.3% | -9.5% / -10.1% |
| clickbench_jsonl | +2.7% / +2.9% | +2.1% / +2.5% | +1.0% / -0.2% | +1.8% / +0.6% |
| clickbench_iceberg | +0.5% / +0.7% | -1.6% / -1.3% | -2.8% / -3.8% | -4.5% / -5.0% |
| tpch_other | -1.9% / -1.5% | -5.3% / -4.7% | -6.1% / -7.2% | -10.2% / -11.1% |

Fleet flags are `OPTERYX_TARGET_SVE2`'s; floor flags are `-march=armv8-a+crc+aes -mtune=generic`.

- **On the workers' build the tree's decoder is about level with libzstd on ClickBench**, not 20% faster
  as on the M5 and i5. JSONL is slower. The D1 numbers are not met here.
- **The fleet flags slow our decoder by 1% to 7% and leave libzstd within 2%.** It is
  `-mtune=neoverse-n2`; see the profile below.
- **The candidate beats the tree version on every set with the fleet flags**, by 0.5% to 3.1%.
- **The M5 is not a stand-in for Axion here.** Tune on Axion.
- Script and log: `scratch/zstd_fast/core42/axion/`.

### Axion profile, 2026-12-27 [M]

Same machine type and data (no ORC or Iceberg). Fleet flags unless said. Decode time against libzstd,
medians of 5 rounds, last run:

| Build of the candidate | ClickBench | lineitem | Other TPC-H | JSONL |
|---|---|---|---|---|
| g++, as is | -1.9% | -6.6% | -4.1% | +2.1% |
| g++, two address fixes, floor flags | -7.3% | -14.8% | -13.3% | +2.5% |
| **g++, two address fixes, `-fno-schedule-insns`** | **-9.0%** | **-17.0%** | **-16.0%** | **+1.4%** |
| clang 19, as is | -11.4% | -19.2% | -17.5% | -4.6% |

- **The compiler is a large part of the difference between the M5 and Axion.** The M5 figures are clang's,
  and the workers' build uses g++. The i5 figures are g++'s, so this does not explain x86.
- **The table lookups set the pace.** g++ merges the three table addresses into one and adds the
  difference back, and adds the state after the bits arrive. Both lengthen the chain from one sequence
  to the next. An empty `asm` that hides an address from the optimiser stops each (`HIDE_T`, `HIDE_E`).
- **`-mtune=neoverse-n2` then schedules that chain late.** Turning off g++'s first scheduling pass
  for this file cures it. Whether an attribute on the one function does the same is untested.
- **Matches from far back cost little.** Reading every match with an offset of 32 or more from a small
  hot buffer instead saves only 4% to 6%.
- **Trap:** `-march=armv9-a` with `-mtune=generic` makes JSONL 38% slower. Turning off vectorising
  cures it. JSONL is the set with checksums, so the hash is the suspect. The fleet flags avoid it.
- Hardware counters are not usable on n4a. The new builds matched libzstd on all 11,310 frames but have
  not been fuzzed, nor timed on the M5 or i5.
- Scripts and logs: `scratch/zstd_fast/core42/axion/` (`round3.sh` to `round5.sh`, `hcand.cpp`).

How often a sequence leaves the fast loop, by first reason found, counted on the same samples:

| Set | Leaves | Match over 32 | Literals over 32 | Repeat with no literals | Room or end of run |
|---|---|---|---|---|---|
| clickbench_rugo | 6.8% | 5.2% | 0.7% | 0.3% | 0.6% |
| tpch_lineitem | 1.3% | 0.0% | 0.0% | 0.2% | 1.1% |
| clickbench_orc | 11.3% | 7.9% | 2.0% | 1.2% | 0.2% |
| clickbench_iceberg | 7.8% | 6.2% | 0.8% | 0.4% | 0.5% |
| tpch_other | 2.6% | 0.0% | 0.2% | 0.8% | 1.7% |
| clickbench_jsonl | 48.3% | 39.2% | 1.4% | 7.4% | 0.3% |

So a repeat with no literals is not worth a fast path on parquet. Nearly half of JSONL's sequences
leave, mostly for long matches, which is the likely reason it is the weak set.

### Minimum match length when writing, 2026-12-27 [M]

Every frame of the two gate sets recompressed on the M5 with libzstd 1.5.7 (`scratch/zstd_fast/core39/sweep.cpp`).
Decode is the tree's decoder, one thread, median of 5 interleaved rounds. Write time is one pass. The
gate sets as stored are byte-for-byte the size of level 4 with its own minimum match (5), so that is
the baseline.

| Level, minimum match | ClickBench: size / decode / write | lineitem: size / decode / write |
|---|---|---|
| 4, own (today) | 872.5 MB / 975 ms / 5.5 s | 469.9 MB / 508 ms / 2.8 s |
| 4, 6 | +1.7% / -6.5% / -10% | +0.8% / -2.2% / +2% |
| 4, 7 | +10.4% / -10.9% / -15% | +1.5% / -5.7% / -1% |
| 7, own | -7.7% / -6.8% / 2.8x | -3.7% / -3.5% / 3.3x |
| 7, 6 | -6.7% / -12.8% / 2.5x | -4.0% / -7.9% / 3.2x |

- **Fewer sequences decode faster, as expected:** ClickBench goes from 187M to 134M at 7 with 6.
- libzstd gains about as much, so this does not depend on our decoder.
- At level 7 a minimum match of 7 gives the same files as 6.
- Not measured: x86, Axion, or whole queries.

The same frames split by column type (`split_types.py`), median of 7 rounds, minimum match 6 against the
level's own:

| Columns | Level | ClickBench: size / decode / write | lineitem: size / decode / write |
|---|---|---|---|
| Strings | 7 (storage profile) | -0.5% / -5.6% / -9% | -2.2% / -6.5% / -10% |
| Strings | 4 | +0.6% / -3.2% / -6% | +0.4% / -3.3% / +1% |
| Numbers | 4 | +3.6% / -10.5% / -22% | +1.1% / -2.6% / -2% |

- Level 7 still does nothing for numbers, which agrees with the August ruling.
- **The strings row hides a loss.** Those columns hold text and dictionary codes, and only large text
  pages gain. Level 7, minimum match 6 against its own:

| Pages of string columns | ClickBench: size / decode | lineitem: size / decode |
|---|---|---|
| Text, over 1 MB | -1.2% / -5% | -2.4% / -6% |
| Text, 256 KB to 1 MB | -0.8% / -3% | too few |
| Text, up to 256 KB, in a file with large row groups | -2% / -7% | not measured |
| Text, up to 256 KB, in a file with 62,500-row groups | +0.3% to +2% by column | not measured |
| Dictionary codes | +3.8% / -13% | +2.9% / -12% |

**In the writer from 2026-12-27 (approved that day):** minimum match 6 for the storage profile's text
pages over 256 KB, and nothing else. Whole files in that profile: about -0.6% size and -2.9% decode on
ClickBench, -0.9% and -2.7% on lineitem [E, summed from the parts]. Files without large text pages, and
every file in the default profile, come out as before.

### Benchmark files rewritten in the storage profile, 2026-12-27 [M]

**Provisional: another agent was benchmarking on the same Mac that afternoon, so these timings may be wrong.
Sizes are not affected.**

The local benchmark files copied row group for row group with today's writer, in the default and the
storage profile. All values match the originals. M5, today's decoder, 6 interleaved rounds, a new
process each round, files in the page cache. Medians of the paired differences in elapsed time.

| Suite | Default, today's writer, vs current files | Storage vs default | Storage vs current files |
|---|---|---|---|
| TPC-H SF10 | -1.3% (6/6 faster) | -0.4% (4/6) | -2.0% (6/6) |
| ClickBench, 40 of 43 queries | -2.1% (4/6) | -1.5% (6/6) | -3.7% (6/6) |

- **Size, storage vs default:** ClickBench -5.1%, TPC-H -3.4%.
- **Much of the gain over the current files is the newer writer,** which stores some number columns
  delta-packed where they were plain. It is not zstd.
- **ClickBench leaves out Q32, Q33 and Q34:** the same files took 0.2 s to 1.3 s from round to round, which
  hides everything else. With them the total shows no difference. Cause not looked into.
- Long-string scans gain most from storage: Q20 about 175 ms against 193, Q22 190 against 203.
- Remote reads, repeat runs and Axion were not timed. Scripts: `scratch/zstd_fast/core39/mirrors/`.

### Barely compressible literals stored raw, 2026-12-28 [M] (in the encoder, approved that day)

A block's literals are now Huffman-coded only if that takes them to 7.5 bits each or fewer, table included.
zstd asks for a saving of 1/64; ours asks for 1/16. One line in `third_party/zstd/compress/zstd_compress_literals.cpp`.
It applies to everything that encoder writes, and only to new files.

The two gate sets recompressed on the M5 with our encoder, both ways (`scratch/zstd_fast/core43/enc.cpp`).
Decode is the tree's decoder, one thread, best of 5 interleaved rounds. All output was checked.

| Level | ClickBench: size / decode | lineitem: size / decode |
|---|---|---|
| 4 (default profile) | +0.17% / -2.3% | +0.20% / -5.1% |
| 7, minimum match 6, on every page | +0.22% / -2.7% | +0.09% / -2.9% |

- Writing is no slower (one pass: 0.5% to 3% faster).
- **Why 7.5.** On a 4-vCPU n4a that reads 415 to 760 MB/s, with decoding on 4 cores at the M5's speed, a pass over
  the ClickBench set gains 2 to 3 ms net at 7.5 bits. At 7 bits it is between 1 ms gained and 14 ms lost [E].
  At 7 bits decode is 8.6% faster and files 1.55% larger, so 7 wins only where reading is not the limit.
- Not measured: Axion, x86, libzstd as the reader, whole queries.

### Building Huffman tables faster, 2026-12-28 [M] (in the tree, sha256 `c11774a573f8`)

On the M5 a table took 1,250 ns on ClickBench: 670 to count and sort the symbols, 370 to read their weights,
120 to fill the cells, 95 for the weights' own FSE table. Neighbouring symbols often have the same weight, so
each waited for the last one's count. Four quarters of the symbols are now counted and sorted side by side,
which takes 220 ns. Whole decodes against the version before, best of 8 interleaved rounds:

| ClickBench parquet | lineitem | ORC | JSONL | Iceberg | Other TPC-H |
|---|---|---|---|---|---|
| -1.8% | -0.3% | -0.8% | -2.1% | -2.0% | -0.5% |

- Files already written gain too. 13 lines more, no more memory.
- Reading eight weights per load gained about 0.2% more for 22 lines. Dropped.
- **i5, padded branches:** 0.0% to 0.5% faster, no set slower.
- **Fuzz, i5, one hour:** 15,955,850 inputs, five workers, nothing found.
- **Not done:** Axion. Script: `scratch/zstd_fast/core43/mk_tab.py`, argument `sort`.

### Huffman, one or two symbols per lookup by block, 2026-12-28 [M] (dropped)

M5, every four-stream Huffman block timed by each method (`scratch/zstd_fast/core43/`). Share of decode time:

| Set | Streams | Tables | Best method for every block | The rule below, whole decodes |
|---|---|---|---|---|
| clickbench_rugo | 16.0% | 4.7% | -1.6% | -0.8% |
| tpch_lineitem | 8.5% | 1.0% | -0.5% | -0.1% |
| clickbench_orc | 25.1% | 3.1% | -5.1% | -4.3% |
| clickbench_jsonl | 13.7% | 6.5% | -1.3% | +0.2%, noise |
| clickbench_iceberg | 17.2% | 4.7% | -1.5% | -0.5% |
| tpch_other | 7.8% | 1.0% | -1.5% | -1.2% |

- **Rule:** two symbols for 4,000 literals or more that average under 7.25 bits, from a 12-bit table (16 KB).
  110 lines. The average alone is not enough: small blocks don't repay the table.
- More symbols per refill for narrow tables gains 0.2% or less on every set. Dropped.
- **Dropped: slower on the i5** (padded branches, against the tree with the faster table build): ClickBench parquet
  +2.7%, lineitem +0.9%, ORC +2.2%, JSONL +3.7%, Iceberg +2.4%, other TPC-H +0.1%. Why was not looked into.
- Not measured: Axion.
- What is left to try: `scratch/zstd_fast/HUFFMAN_LIST.md`.

### Building FSE tables faster, 2026-12-28 [M] (dropped)

- Building them is 5% to 6% of a decode on the M5. Two changes were tried: filling the four quarters of a table side by
  side, and dealing the symbols out from a list.
- **M5, both:** ClickBench parquet 0.0%, lineitem -0.8%, ORC +0.7%, JSONL +1.7%. The list alone: +0.5% to +1.3%.
- **Not measured:** Axion, where it takes about 2.6 ns a cell against 1.5 on the M5.

## 10. Decisions

| | Decision | Ruling |
|---|---|---|
| **D1** | What must the decoder achieve to replace libzstd? | **RULED 2026-12-26, replacing the earlier 5% overall gate:** at least 10% less decode time on ClickBench parquet **and** on TPC-H lineitem, each on its own, on at least one architecture; **and** no corpus slower beyond noise on either architecture. Baseline is libzstd 1.5.7 with context reuse. Otherwise the decoder is deleted. |
| **D2** | Name and location? | **RULED 2026-12-26:** `third_party/mabel/zstd`, alongside our other components. |
| **D3** | Include the encoder now? | **RULED 2026-12-26:** no. Decide after Phase 3. |
| **D4** | Streaming window limit for `.zst` text? | **RULED 2026-12-26:** 128 MB, which matches today's behaviour. |
| **D5** | Where does libzstd's decoder stay? | **RULED 2026-12-26:** in the repo for tests and fuzzing, and linked only into the WebAssembly build, which is 32-bit. Everywhere else uses ours. |

## 11. Cheaper alternatives

These overlap with the goal and don't depend on it:

- **Reuse a context in ORC and skene.** A few lines, and it captures H5 now.
- **Decompress less.** Page pruning and the page cache avoid whole frames, which no
  decoder can match.
- **Write frames that decode faster.** We control the parquet and skene writers. ORC is
  read-only for us, and parquet, ORC and Avro must all accept other tools' files. Our
  frames already declare their size and carry no checksum. The remaining lever is match
  length: on ClickBench, matches of 6 bytes or less are 42% of sequences but 18% of match
  bytes. The vendored encoder already exposes a minimum match length, so this can be tried
  without our own encoder or decoder. Fewer sequences should help libzstd too. It trades
  file size for CPU, so it touches the 2026-08-11 codec ruling and needs its own go-ahead.
