# Reading and writing Vortex files

Status: ACTIVE — the metadata parser (§9.2), integer / float / string decoders (§9.3, §9.5), the unpack kernel (§9.4) and the first engine scan (§9.9) are built. Un-parked 2026-12-10: trigger (2) of the
2026-12-06 ruling is met (user: ClickHouse's Vortex reader is faster than our Parquet reader on
ClickBench). §4, §5 and §9 were rewritten that day from the Avro-shaped wiring this document
first proposed to the Parquet pattern.

Ruled 2026-12-10 (detail in §11):
- D0 native C++ in rugo, read and write, following the Parquet pattern.
- D1 NVARCHAR / INTERVAL / VARIANT are written as `opteryx.*` extension types.
- D2 the writer emits FoR + bit-packing for integers from the start, and targets edition
  `core2025.10.0` (`vortex.stats`).
- D3 `vortex-data==0.97.0`, test-only (`tests/requirements.txt`).
- D4 our own minimal FastLanes / ALP / FSST / onpair codecs; nothing vendored.
- D6 the full write path: engine sink and catalog.
- D7 lists → ARRAY, nested structs → JSON text (NVARCHAR, as Parquet folds them), on read. Built (§9.18).
- D8a the Parquet pipeline's local-IO and output-contract block moves to a shared rugo header.
- D11 `vortex.onpair` is read.

- `MorselRef::rg_idx` is renamed to a format-neutral name, after the D8a move.

Open: D8b (remote fetch sharing), D9 (chunk cache contents), D10 (acceptance numbers). D5 is moot while Nimble is unratified.
First census findings are in §9.1; two of them contradict §1 and §2.3 as first written.
Date: 2026-10-23, revised 2026-12-10
Not re-verified on 2026-12-10: the format facts in §2 are as read on 2026-10-23. Vortex was
0.96.0 on 2026-12-06 with `core2026.08.3` still the latest frozen edition; P0 re-reads the
source at the pinned version before any decoder is written.
Sources: vortex-data/vortex `develop` (pushed 2026-10-23), Apache-2.0 —
`vortex-file/flatbuffers/vortex-file/footer.fbs`, `vortex-layout/flatbuffers/vortex-layout/layout.fbs`,
`vortex-array/flatbuffers/vortex-array/{array,dtype}.fbs`, `vortex-file/src/{lib,strategy}.rs`,
`vortex-layout/src/layouts/{zoned,dict,chunked,flat,struct_}/mod.rs`,
`vortex-array/src/arrays/{primitive,dict,varbinview}/vtable/mod.rs`, `vortex-btrblocks/src/builder.rs`,
`vortex-ffi/{Cargo.toml,cinclude/vortex.h}`, root `Cargo.toml`; docs.vortex.dev `specs/file-format`,
`specs/dtype-format`, `specs/versioning/editions`, `getting-started/cpp`; ClickHouse PR
ClickHouse/ClickHouse#112950 (open). Container and metadata claims below come from the `.fbs`
files. Vortex has **no written byte-level spec for array encodings**: the Rust source is the
spec. Where I have not read the source, I say so (marked *unverified*).

## 0. How we implement it — decision D0

Vortex is no longer a moving target at the container level. The file format has been
"stable since 0.36.0". Readers keep support for every component in a frozen **edition**
(`core2025.05.0` → `core2026.08.3`, §2.7). Forward compatibility, where an old reader opens a
newer writer's file, is "planned before 1.0" and not implemented today. The project moved to
LF AI & Data (Aug 2025). DuckDB ships read/write (Jan 2026), and ClickBench carries
`datafusion-vortex` and `duckdb-vortex` entries (`scratch/ClickBench-167/`).

There are two ways to get it:

| | (a) Native C++ in rugo | (b) Link the Rust `vortex` crate through `vortex-ffi` |
|---|---|---|
| What we build | A second implementation of the format: FlatBuffers + protobuf metadata, layouts, a fixed set of array decoders and encoders | A C++ shim over `vortex.h` (`vx_data_source`, `vx_scan`, `vx_partition_next`, `Writer`) and Arrow C Data → draken import |
| Dependencies | none new: zstd, lz4, miniz/libdeflate are already vendored | the vortex workspace: arrow-rs 59.2 (`arrow-array`, `-schema`, `-cast`, `-ipc`, …), `object_store`, `async-*`, `flatbuffers`, `prost`, `fastlanes`, `fsst-rs`, … ClickHouse's PR needed **127 vendored crates** |
| Lives in | `rugo/` → both the rugo and opteryx_core wheels | `src/` (opteryx_core only). The rugo wheel is "no Rust" by construction, so standalone rugo gets no Vortex |
| Data reaches the engine as | draken vectors built directly from the encoded buffers. Dict and constant arrive as draken shapes, and bit-packed codes unpack straight into `selection` (COMPRESSAWARE) | Arrow C Data arrays. `vx_array_canonicalize` decompresses everything, so the encodings that are Vortex's reason to exist are gone before we see them |
| Execution ownership | ours: the native scan source claims work on our scheduler | Vortex runs its own runtime (`vx_runtime_set_worker_threads`) inside our execution — §2 of CLAUDE.md says the engine owns scheduling |
| API stability | the file format (frozen editions) | the C API: "treat as entirely unstable" |
| Encoding coverage | what we implement; everything else is refused by name | complete, including future editions |
| Time to correct reads | months (§9) | weeks |

ClickHouse took (b). Their notes are a warning, not a template. Reads started at a
**26.8× slower geomean than their Parquet** on ClickBench and reached ~1.2× after tuning, with
selective queries still 1.5–5.5× slower. Review found float pushdown using total ordering
(`-0.0` and `NaN` rows wrongly pruned), and decode allocations bypassing their memory limit.
Writing is single-threaded.

**Recommendation: (a).** The reason to read Vortex is its encodings: FastLanes bit-packing,
FoR, ALP, FSST, dict, run-end, and 8192-row zone maps. Route (b) throws those away at the
boundary and puts a second scheduler inside ours. Route (a) is the Parquet/Avro precedent.
Its cost is an encoding surface that grows every edition, so §1 bounds it and §9 starts by
measuring which encodings real files actually contain.

If the goal is only "opteryx can open a `.vortex` file someone hands us", that is (b), and
§10 sketches it.

**Ruled 2026-12-10: (a).** One thing to hold in view: the reader that fired the trigger is
ClickHouse's, which is route (b) — the Rust crate behind FFI. So the fastest Vortex reader we
have been beaten by is the reference implementation, and (a) means matching its decoders
ourselves. That is what §8 risk 5 and the acceptance measure in §9 are for.

## 1. Scope

**In:**
- rugo: a C++ Vortex **reader** and **writer**. Both are opteryx-free, with no Python on the
  decode or encode path, and take draken vectors in and out. A Python edge provides
  `rugo.vortex.read_vortex` / `write_vortex` / `read_metadata`, and the CLI gets `info` /
  `schema` / `count` / `convert`.
- Reader: every component of the frozen `core` editions that the reference writer's
  default strategy emits (§2.6), confirmed by the P0 census (§9), plus both stats layouts
  (`vortex.stats` for pre-0.84 files and `vortex.zoned` for current ones).
- opteryx: `.vortex` as a dataset format, scanned by a native Source, with zone-map pruning
  done in-scan and file-level statistics feeding the manifest.
- Conformance in both directions: files written by Vortex read correctly in rugo, and files
  rugo writes read correctly in Vortex (§7).

**Out (refused by name, never silently degraded):**
- `vortex.pco`. Pcodec has no C/C++ implementation; it is Rust-only. The default writer
  excludes it, but the "compact" preset uses it.
- `vortex.variant`, `vortex.parquet.variant`, `vortex.map`: the 2026-08 editions, revisited
  on first sighting. (`vortex.onpair` was on this list until 2026-12-10; the default writer
  emits it, so it is read — D11.)
- Every draft edition: `tensor*`, `spatial*`, `json*`, `zstd2026.02.0` (`vortex.zstd_buffers`),
  `preview*`.
- Encryption (`EncryptionSpec` is an empty table today), the proposed WASM-embedded decoders,
  the IPC stream format, and CUDA.
- Union, Variant and Map dtypes. (D7 ruled lists and nested structs in; Map was not part of
  that ruling and stays refused.)

## 2. The format, as we would implement it

All integers are little-endian. There are two metadata codecs. **FlatBuffers** carries the
structure: postscript, footer, layout tree, array tree, dtype. **Protobuf** (prost) carries
per-encoding and per-layout metadata blobs and the `ScalarValue` bytes inside statistics.
Both decoders are hand-written and minimal. The precedent is `rugo/src/parquet/thrift.hpp`.

### 2.1 File envelope
```
"VTXF" | segments… | [user metadata segs] | [DType fb] | Layout fb | [Statistics fb] | Footer fb | Postscript fb | u16 version | u16 postscript_len | "VTXF"
```
The postscript is at most 65 528 bytes (`u16::MAX − 8`). One tail read of 64 KiB covers the
8-byte EOF and the postscript, and usually the footer too. That is two round trips worst
case, by design.

### 2.2 Postscript
`Postscript { dtype, layout (required), statistics, footer (required): PostscriptSegment; metadata: [PostscriptMetadata] }`
`PostscriptSegment { offset:u64; length:u32; alignment_exponent:u8; _compression; _encryption }`
User metadata holds at most 16 entries, each keyed by a non-empty UTF-8 key of ≤ 64 bytes. It
is not read by default. The dtype segment is optional: a writer may use `exclude_dtype`, in
which case the reader must be given the dtype. We refuse such files unless the catalog
supplies a dtype.

### 2.3 Footer: the dictionaries everything else indexes into
```
Footer { array_specs:[{id:string}]; layout_specs:[{id:string}]; segment_specs:[SegmentSpec];
         compression_specs:[{scheme:u8}]; encryption_specs:[{}] }
struct SegmentSpec { offset:u64; length:u32; alignment_exponent:u8; _compression:u8; _encryption:u16 }
CompressionScheme: None=0, LZ4=1, ZLib=2, ZStd=3
```
Encoding IDs are **strings** such as `"fastlanes.bitpacked"`, dictionary-encoded per file. On
open, every `array_specs` / `layout_specs` id is resolved against our registry, and **any
unknown id fails the open, naming the id**. Failing at open, not at first decode, is what
makes "refused by name" cheap and honest. The `_compression` field of `SegmentSpec` is
"reserved, not used in the current version". We refuse a file that sets it to non-zero.

### 2.4 Layout tree
`Layout { encoding:u16 → layout_specs; row_count:u64; metadata:[ubyte] (prost); children:[Layout]; segments:[u32] → segment_specs }`

| Layout | Children | What the reader does |
|---|---|---|
| `vortex.struct` | one per field (+ validity) | projection: walk only the projected fields |
| `vortex.chunked` | row partitions | locate the chunks covering a row range (binary search on cumulative `row_count`) |
| `vortex.flat` | none; one segment holding a serialized Array (§2.5) | decode |
| `vortex.dict` | values layout + codes layout. Metadata `DictLayoutMetadata{codes_ptype, is_nullable_codes, all_values_referenced}` | decode the values once per column per file, then the codes per chunk → a draken **dict-shape** vector |
| `vortex.stats` (core2025.05.0) / `vortex.zoned` (core2026.08.0, current default) | data + `zones` table: one row of aggregates per zone (`min`, `max`, `null_count`, `nan_count`, `bounded_min/max`) | prune: evaluate the predicate's falsification against `zones`, then forward surviving row ranges to `data` |

**This is the main structural difference from Parquet.** The default writer splits the root
struct into columns *before* repartitioning (§2.6). Each column is then chunked and coalesced
to its own byte target, so **chunk boundaries do not line up across columns**. There are no
row groups. A scan unit is a *row range*. Each projected column decodes the chunks that
overlap the range and slices them. Zone boundaries (8192 rows) are the only
cross-column-aligned grid, because zoning runs on fixed 8192-row repartitions.

### 2.5 Arrays inside a flat segment
```
Array     { root: ArrayNode; buffers: [Buffer] }
ArrayNode { encoding:u16 → array_specs; metadata:[ubyte] (prost); children:[ArrayNode]; buffers:[u16]; stats:ArrayStats }
struct Buffer { padding:u16; alignment_exponent:u8; compression:u8 (None=0, LZ4=1); length:u32 }
ArrayStats { min, max, sum: [ubyte] (protobuf ScalarValue); min/max_precision (Inexact|Exact); is_sorted; is_strict_sorted; is_constant; null_count; uncompressed_size_in_bytes; nan_count }
```
An array is a tree of encodings. For example, `dict(codes = fastlanes.bitpacked(…), values = vortex.fsst(…))`
is a compressed dictionary whose codes are bit-packed and whose values are FSST strings. Each
node's metadata is a prost message, or empty for `vortex.primitive`. Buffers carry their own
alignment and optional LZ4. *Unverified:* the exact framing of message versus buffers inside
the flat segment (where the flatbuffer sits, and its length prefix). P0 confirms it from
`vortex-array/src/serde.rs`.

`ArrayStats` arrive per node at no extra cost. `is_sorted`, `is_constant` and exact `min`/`max`
map straight onto draken `flags` hints, such as `DRAKEN_DICT_KEYS_SORTED` when a dict's values
node says `is_sorted`. A hint that is absent stays "don't know".

### 2.6 What the reference writer emits by default
From `vortex-file/src/strategy.rs` (`WriteStrategyBuilder::build`), outermost first:
1. A table strategy splits the root struct into columns.
2. Each column is repartitioned to multiples of **8192 rows** (`row_block_size`).
3. `ZonedStrategy` computes the 8192-row zone table, compressed and stored flat.
4. `DictStrategy` dictionary-encodes a column where a probe compression says it pays. The
   values are compressed and stored flat, and the codes continue down the pipeline.
5. Chunks are coalesced to `data_block_target_bytes`. The source comment justifies ~1 MiB
   segments for S3 (Durner et al., VLDB 16).
6. Each chunk is compressed with the BtrBlocks-style cascading compressor. In `Default` mode
   it **excludes Zstd and Pco**. `IntDictScheme` is excluded because step 4 already applies
   dictionaries.
7. Nearby chunks are buffered to 2 MiB, then chunked → flat.

So the encodings a default-written file can contain are the BtrBlocks scheme set minus Zstd
and Pco. The census in P0 replaces this reasoning with counts.

### 2.7 Editions and the v1 reader set

| Edition (min crate) | Components | v1 |
|---|---|---|
| core2025.05.0 (0.36) | `fastlanes.bitpacked`, `fastlanes.for`, `vortex.alp`, `vortex.alprd`, `vortex.bool`, `vortex.bytebool`, `vortex.chunked`, `vortex.constant`, `vortex.datetimeparts`, `vortex.decimal`, `vortex.decimal_byte_parts`, `vortex.dict`, `vortex.ext`, `vortex.fsst`, `vortex.list`, `vortex.null`, `vortex.primitive`, `vortex.runend`, `vortex.sparse`, `vortex.struct`, `vortex.varbin`, `vortex.varbinview`, `vortex.zigzag`. Layouts `chunked`, `dict`, `flat`, `stats`, `struct`. Dtypes `date`, `time`, `timestamp` | **all** |
| core2025.06.0 (0.40) | `vortex.pco`, `vortex.sequence`, `vortex.zstd` | `sequence`, `zstd`. **Refuse `pco`** |
| core2025.10.0 (0.54) | `fastlanes.rle`, `vortex.fixed_size_list`, `vortex.listview`, `vortex.masked` | all |
| core2026.08.0 (0.84) | layout `vortex.zoned`. Aggregates `min`, `max`, `null_count`, `nan_count`, `bounded_min/max` | all (current default files need it) |
| core2026.08.1 / .2 / .3 (0.84–0.85) | `vortex.onpair`, `vortex.map`, `vortex.variant`, `vortex.parquet.variant`, dtype `vortex.uuid` | `uuid` (→ DRAKEN UUID), `onpair` (D11). Refuse the rest |

**Open in the source:** `fastlanes` exports `bitpacked_v2_id`, `for_v2_id`, and
`decimal_byte_parts_v2_id`. The v2 variants carry per-block bit widths and per-chunk
references. They do not appear by those names on the editions page. P0 establishes their id
strings and editions. If current default files use them, they are v1.

### 2.8 Decoding notes per encoding (the real work)
- **fastlanes.bitpacked / for / rle**: FastLanes' "unified transposed layout", 1024-value
  blocks interleaved across lanes. It is designed to auto-vectorise on any SIMD width.
  Bit-packed arrays carry *patches* (exceptions) as a sparse child. The decoder is a
  specialised template per bit width × output type, with NEON and AVX2 verified by
  disassembly. This one decoder decides whether Vortex scans beat our Parquet scans.
- **vortex.dict** codes are a primitive child, often itself bit-packed. They unpack directly
  into the draken `selection` buffer (uint32), and the values become the dict `data`. No
  materialisation.
- **vortex.constant** → draken constant shape. **vortex.sequence** (`a + i·b`) materialises,
  and for `a=0, b=1` it is the identity selection.
- **vortex.runend** and **fastlanes.rle** expand at the scan boundary. RLE does not exist past
  the scan (§11 of CLAUDE.md).
- **vortex.sparse**: fill value plus patch indices and values.
- **vortex.alp / alprd**: floats as scaled integers plus exceptions, or real-double split.
- **vortex.fsst**: a symbol table of ≤ 255 symbols of ≤ 8 bytes, codes into a German-string
  arena. Over a dict's values this happens once per file per column.
- **vortex.varbinview** uses 16-byte Umbra views: `len` plus 12 inline bytes, or `len` +
  prefix + `buffer_index` + `offset`. Draken's `DrakenStringSlot` is the same idea with one
  arena and no `buffer_index`. Single-buffer views copy across as slots. Multi-buffer views
  rebase offsets into one arena.
- **vortex.zigzag, datetimeparts** (days/seconds/subseconds → TIMESTAMP64),
  **decimal_byte_parts** (most-significant part plus lower parts → DECIMAL / DECIMAL128),
  **masked** (validity wrapper), **zstd** (vendored zstd), **bytebool**: small decoders.
- Buffer-level LZ4 (`Buffer.compression = 1`) uses vendored lz4. Segment ZLib/ZStd/LZ4 are
  reserved and refused (§2.3).

## 3. Type mapping (Draken ⇄ Vortex DType) — decision D1

| Vortex | Draken | Notes |
|---|---|---|
| Null | NULL | |
| Bool | BOOL | `bytebool` decodes to bits |
| Primitive I8–I64 / U8–U64 | INT8–INT64 / UINT8–UINT64 | |
| Primitive F16 | — | **refuse** (no scalar fp16 type; VECTOR_FP16 is an embedding type) |
| Primitive F32 / F64 | FLOAT32 / FLOAT64 | |
| Decimal(p ≤ 18, s) / (p ≤ 38) | DECIMAL / DECIMAL128 | p > 38 (i256) → refuse |
| Utf8 | VARCHAR | written as Utf8 |
| Binary | VARBINARY | |
| Ext `vortex.date` (storage I32 days) | DATE32 | |
| Ext `vortex.time` | TIME32 / TIME64 by unit | |
| Ext `vortex.timestamp` (unit, tz) | TIMESTAMP64 | tz semantics follow our existing Parquet `isAdjustedToUTC` handling |
| Ext `vortex.uuid` | UUID | |
| List / FixedSizeList / ListView | ARRAY | D7 (built, §9.18): elements integer, float, bool, utf8, binary, or lists of them; other elements refused by name |
| Struct (nested, non-root), or a list holding structs | NVARCHAR | D7 (built, §9.18): one JSON document per row, by the rendering rules at the top of `rugo/src/parquet/nested_json.hpp` |
| Ext `opteryx.nvarchar` / `opteryx.interval` / `opteryx.variant` | NVARCHAR / INTERVAL / VARIANT | D1 (ruled); written by rugo only |
| other Extension ids | — | **refuse by name**. Never read as their storage type |
| Map, Union, Variant | — | refuse |

**D1:** NVARCHAR, INTERVAL and VARIANT have no Vortex dtype. There are two options. Option 1
tags them as `Extension{id:"opteryx.<type>", storage}`. Vortex readers would then refuse the
column, because unknown extensions need a registered plugin. Option 2 refuses them on write.

**Ruled 2026-12-10: option 1, tag as extensions.** With the catalog write path (D6), refusing
would mean a table holding one of these types could not be Vortex at all.
- Ids `opteryx.nvarchar`, `opteryx.interval`, `opteryx.variant`. The id carries the type; any
  parameters go in the extension's metadata bytes.
- Storage dtype for each is **not chosen yet**. It follows how the Parquet writer stores the
  same type today (INTERVAL there is the 16-byte `[int64 months][int64 µs]` slot as FLBA),
  mapped onto a plain Vortex dtype so the zone tables and encodings still apply to it. I have
  not read the Parquet writer's handling of NVARCHAR and VARIANT; that is read first.
- Reader: `opteryx.*` ids are the one exception to "other extension ids are refused" in the
  table above, and an `opteryx.*` id we do not know is still refused by name.
- Stated cost: another Vortex reader refuses these columns (an unknown extension needs a
  registered plugin). It reads the file's other columns only if it projects around them;
  whether the reference reader can open such a file at all is checked with `vortex-data` in
  P4, not assumed. So the writer's hard requirement is narrower than Parquet's "PyArrow must
  read it": **a file with no `opteryx.*` column must read in `vortex-data`; a file with one
  is Opteryx-readable by design.**
- A nested struct read as JSON text (D7) is an NVARCHAR column from then on, and is written as
  one; the writer has no struct path.

## 4. Placement, dependencies, build

- `rugo/src/vortex/` (C++17, opteryx-free, draken allocator):
  - `flatbuf.hpp`: a minimal hand-written FlatBuffers reader and builder. It does vtable
    lookup by slot, never by fixed offset, so appended fields stay tolerated. The Nimble
    proposal designs the same file. **D5:** share it (`rugo/src/common/flatbuf.hpp`) if both
    land.
  - `proto.hpp`: a minimal protobuf wire decoder and encoder (varint, zigzag, fixed64,
    length-delimited, unknown-field skip) for prost metadata and `ScalarValue`.
  - `envelope.{hpp,cpp}` (EOF, postscript, footer, registry resolution),
    `dtype.{hpp,cpp}`, `layout.{hpp,cpp}` (tree, row-range planning across unaligned column
    chunks, zone pruning), `array_decode.{hpp,cpp}` plus one TU per encoding family
    (`fastlanes_*.hpp`, `alp.hpp`, `fsst.hpp`, …), `array_encode.{hpp,cpp}`,
    `io_pipeline.hpp` (§5.2: the engine's scan pipeline, the counterpart of
    `rugo/src/parquet/io_pipeline.hpp`), `_vortex_writer.hpp` (the pure-C++ encoder over
    plain buffers, as `_parquet_writer.hpp`), `_vortex_column_wrap.cpp` (GIL edge only), and
    `vortex_reader.pxi` / `vortex_writer.pxi` included from `rugo/src/rugo_native.pyx`, as
    Parquet's are.
  - `rugo/vortex.py` mirrors `rugo/parquet.py`: `read_vortex` (streaming, projected, zone
    pruning then row-level filtering), `read_metadata`, `write_vortex`. The CLI learns
    `.vortex`.
- Dependencies, all already in `third_party/`: zstd, lz4, miniz/libdeflate. **D4, ruled 2026-12-10: we write our own
  minimal FastLanes, ALP, FSST (and onpair) codecs; CWI's C++ references are not vendored.**
  The architect's reason: the general-purpose versions carry paths we do not need, and those
  cost speed. "Minimal" is the brief: each decoder covers exactly the forms Vortex files
  contain (the widths, types and patch layouts the census finds), decodes straight into
  draken buffers, and has no option, dispatch layer or format variant that no file uses.
  NEON and AVX2 paths are ours and verified by disassembly. No CWI code enters the tree,
  including for tests: the oracle is `vortex-data` (D3), which reads and writes real files.
- Build: the sources are added to the shared rugo extension definition in
  `build_common.py`, so both wheels get them identically. Header-only edits need
  `make compile` (the `make c` trap).

## 5. opteryx wiring

Reading:
- `opteryx/models/dataset_format.py`: `".vortex": VORTEX`, with
  `SCAN_READERS[VORTEX] = "Vortex Reader"`. Datasets stay single-format.
- Planning node `VortexReadNode` reads the dtype segment of the first file for the relation
  schema, and translates the projection to struct-layout field paths.
- Manifest: file-level `FileStatistics.field_stats` (per-field min/max/null_count) feed the
  catalog manifest at registration. Unlike Nimble, **foreign Vortex files carry real
  pruning stats**.
- Nothing Python on the per-morsel path. No pure-Python fallback.

### 5.1 What "the Parquet pattern" is (as it stands in the tree, 2026-12-10)

Avro and ORC are the *basic* pattern: local files only, a decode pool owned by the scan
Source, pushdown/limit/top-N declined at bind. Parquet is the *first-class* pattern, and it is
the one Vortex follows:

| Piece | Parquet today | Vortex |
|---|---|---|
| IO + decode pipeline, pure C++, in rugo | `rugo::ParquetIOPipeline` (`rugo/src/parquet/io_pipeline.hpp`): workers read + decode with no GIL; local `pread`/whole-file mmap (`LocalFileTable`), HTTP/GCS range GETs under `RUGO_ENABLE_HTTP`, coalesced into fetch blocks | `rugo::VortexIOPipeline` (`rugo/src/vortex/io_pipeline.hpp`), same shape |
| Output contract | `MorselRef` of `ColumnOut`s: draken-allocated direct buffers (`DK_*` dense and dict kinds), `survivor_mask`, `key_mask` | the **same** `MorselRef` / `ColumnOut`, from the shared header (D8a, ruled) |
| Engine Source | `NativeParquetScanSource` (`src/cpp/engine/native_parquet_scan_source.hpp`) builds `CxxColumn`s from `ColumnOut` | `NativeVortexScanSource`, reusing the column builder (D8) |
| Unit of work | one row group | one row range on the 8192 zone grid (§5.2) |
| Pruning before fetch | row-group stats, bloom, PageIndex → `PagePrune` (row mask + the byte runs still needed) | zone tables → the same two outputs: a row mask and the segments still needed |
| Predicate on the worker | `Pass1Pred` callback over decoded `DrakenVector`s → `survivor_mask` | same callback, unchanged |
| Join key admission | `KeyAdmission` → `key_mask` | same callback, unchanged |
| Merge-on-read deletes | `DeleteAdmission` in the single-pass Source | same (needed for the catalog write path, P5) |
| Decoded-chunk cache | C7 (`draken/core/chunk_cache.h`), keyed (path, chunk offset) | keyed (path, segment offset); what an entry holds is D9 |
| Footer caches | `parquet_io/footer_disk_cache.py`, `footer_remote_cache.py` | the tail read (postscript + footer + layout + dtype, §2.1) cached the same way |
| Late materialisation | `native_latmat_scan_source.hpp` (WHERE … ORDER BY … LIMIT) | a later phase; row-range addressing makes pass 2 a direct seek |
| Writer | `_parquet_writer.hpp` + `parquet_writer.pxi`; engine sink `parquet_io/parquet_writer.py`; catalog via `data_file_stream` | `_vortex_writer.hpp` + `vortex_writer.pxi`; engine sink and catalog in P5 (D6 ruled) |
| Standalone reader | `parallel_read.cpp` behind `rugo.parquet.read_parquet` | the same split: `rugo.vortex.read_vortex` is a separate, simpler driver over the same decoders |

How separable `io_pipeline.hpp` is, read 2026-12-10 (its file-scope layout, who includes it,
and the remote-fetch members; **not** the body of `ParquetIOPipeline`, lines 2010–4846):

| Lines | What | Parquet-specific? |
|---|---|---|
| 94–370 | `MappingReaper`, the spin-then-block helpers, `LocalFileTable` | No. File scope, no Parquet type in the code (only in comments). |
| 371–842 | `PoolSink`, `DirectKind`, `ColumnOut`, `MorselRef`, `Pass1Pred`, `KeyAdmission`, `pass1_run_predicate`, `morsel_take_*` | Nearly not. File scope. Three Parquet-isms ride in the structs: `MorselRef::rg_idx`, `ColumnOut`'s row-group sort hint and `time_unit`, and `DK_POOL` (the IPC-blob handoff). |
| 843–2008 | `direct_kind_for`, the `build_direct_*` family | Yes: `DecodedColumn` → `ColumnOut`. Vortex has its own equivalent. |
| 2010–5759 | `ParquetIOPipeline` | Yes. The remote machinery — `coalesce_into`, `read_range`, `fetch_ranges_async`, `RemotePlan`, `FetchBlock` — is **members of this class**, using its pools, HTTP clients, tuning knobs, ticket accounting and telemetry. |

The contract types are used by 14 files across three extensions (`pool_reader.so`,
`_operators.so`, the rugo extension), and `LocalFileTable` is deliberately one table per
extension, reached through a pointer bound at construction. A move has to keep that binding.

### 5.2 The scan

- `VortexReadNode` (planning) → `_compile_vortex_scan` → `NativeVortexScanSource` over
  `rugo::VortexIOPipeline`. The file tail is read once per file and shared: postscript,
  footer registries (every encoding and layout id resolved, unknown ids fail the open, §2.3),
  dtype, layout tree.
- **Unit of work = (file, row range aligned to 8192)**, sized to the morsel cap. Workers
  claim ranges. For each projected column a worker decodes the chunks that overlap the range
  and slices them (§2.4). Dict values are decoded once per column per file and shared
  read-only.
- **Zone pruning before fetch:** pushed predicates are evaluated against each column's
  `zones` table before any data segment is fetched. Ranges no zone survives are never read,
  and a range that partly survives carries a row mask, as `PagePrune` does. Float zones
  follow IEEE semantics using `nan_count`. We never trust total-order min/max for `NaN` or
  `-0.0`, which is the bug ClickHouse's review found.
- **Remote:** the segments a claimed range needs, over every projected column, go through
  the range coalescer together. Vortex's ~1 MiB segments (§2.6) are already sized for object
  stores, so this is the same fetch-block planning with segments in place of column chunks.
- The pushed predicate runs on the worker (`Pass1Pred`), then key admission, then deletes.
  COUNT(*) comes from the root `row_count` with no data read.
- Encodings reach the engine as draken shapes, not materialised: `vortex.dict` → `DK_*_DICT`
  with codes unpacked straight into the selection; `vortex.constant` → constant shape;
  `is_sorted` on a dict's values → `dict_sorted`. Run-end and RLE expand in the pipeline
  (§11 of CLAUDE.md).

### 5.3 Writing

`_vortex_writer.hpp` is the pure-C++ encoder over plain typed buffers plus validity, as
`_parquet_writer.hpp` is; `vortex_writer.pxi` extracts those buffers from vectors. Column
chunks encode in parallel on the shared writer pool (`rugo/src/_writer_pool.hpp`). §6 has the
file design. The Parquet pattern also has an engine sink and the catalog path
(`data_file_stream`, Parquet-only today). **D6, ruled 2026-12-10: Vortex gets both** — an
engine sink beside `parquet_io/parquet_writer.py` and the catalog path, so a table can be
created as Vortex. The single-format dataset rule (`opteryx/models/dataset_format.py`) holds:
a catalog table is all Vortex or all Parquet.

What that ruling pulls in, each still to be designed (P5) and none of it read in the tree yet:
how a table declares its format at CREATE; `data_file_stream` and the manifest row for a
Vortex file (file statistics, §5); merge-on-read deletes in the Vortex Source; compaction,
which reads the Parquet footer's layout keys today; and the sibling repos that stamp or read
the manifest's format (`opteryx-iceberg`, `opteryx-catalog`).

With the catalog path, the files Opteryx scans most are the ones Opteryx wrote, which is why
D2's encoding half was ruled the same day: the writer emits FoR + bit-packing from the start
(§6), so a catalog Vortex table carries the encodings this work exists for.

## 6. Writer design (rugo)

The rule is that we write only frozen `core` components ≤ `core2025.10.0`, so **any Vortex ≥
0.54 reads our files**. **Ruled 2026-12-10 (D2 floor): this is the floor.** We write `vortex.stats`, which every
reader since 0.36 understands, and never `vortex.zoned` (0.84). The conformance check is the
reference writer's own: a rugo-written file must contain nothing a
`vx.io.write(..., edition="core2025.10.0")` file could not (§9.1 item 3).
To read before the writer is built, not yet done: whether `vortex.stats` can carry what
`vortex.zoned`'s `bounded_min` / `bounded_max` aggregates carry. If truncated string bounds
exist only in the newer layout, string zone pruning over rugo-written files is weaker than
over reference-written ones, and that comes back to the architect with the measurement.

- Tree: `struct` → per column `stats` (8192-row zones: min, max, null_count, nan_count) →
  `chunked` → `flat`. Chunks are one per `write()` batch, split at a byte ceiling when the
  batch is large. We do not repartition columns independently in v1. Aligned chunks are
  simpler for us and legal for Vortex.
- Encodings are chosen **statically from the draken shape**. There is no BtrBlocks-style
  sampling cascade:
  - constant shape → `vortex.constant`;
  - dict shape (`draken_is_dict`) → `vortex.dict(codes = primitive at the narrowest
    u8/u16/u32, values = the dense encoding of the value type)`;
  - dense integers, dates, timestamps and int64-backed decimals →
    `fastlanes.for(fastlanes.bitpacked)` (**D2, ruled 2026-12-10: from the start**). The
    reference and bit width come from the chunk's min/max, which the writer already computes
    for the zone table, so the choice stays static: no sampling, no patches (the width covers
    the whole range; P0 confirms a patch-free bit-packed array is legal to every reader). A chunk whose range needs the full type width is written
    `vortex.primitive` — that is the encoding's own degenerate case, not a fallback. Dict
    codes are bit-packed the same way. Both ids are `core2025.05.0`, so the reader floor does
    not move; if P0 finds current readers expect the v2 ids (§2.7), which variant we emit
    comes back as a decision.
    Not ruled, and not assumed: ALP for floats, FSST for strings, run-end. They stay out
    until asked for;
  - dense floats → `vortex.primitive`;
  - strings → `vortex.varbinview` (slots map one-to-one, §2.8);
  - bool → `vortex.bool`; nulls → validity child;
  - TIMESTAMP64 → `vortex.ext(timestamp)` over primitive; DECIMAL → `vortex.decimal`.
- File statistics are written (`FileStatistics`), and so are the per-node `ArrayStats` we
  already know from the vector (`is_constant`, `is_sorted` from `flags`, min/max computed as
  the Parquet writer's `compute_stats` does).
- User metadata `writer` = `rugo/<build id>`, the same trust key as the Parquet writer's
  `IsTrustedRugoWriter`.

## 7. Conformance — how we know it is right

Round-tripping our own files proves consistency, not conformance. Unlike Nimble, the oracle
is cheap here. The `vortex-data` Python package (official, 0.89.0 on PyPI, wheels for macOS
arm64, Linux x86_64/aarch64)
can generate and verify fixtures from `dev/` and `tests/` without building Rust. **D3:** add
it as a **dev/test-only** dependency, pinned to one version. It never appears in `opteryx/`,
`rugo/` or `draken/`.
- `dev/vortex_fixtures.py` writes, at the pinned version and with the *default* strategy, every
  dtype in §3; nulls at 0 / 1 / 50 / 99 / 100 %; dict, constant and high-cardinality strings;
  floats with NaN and ±0.0; sorted and unsorted ints; multi-chunk columns with unaligned chunk
  boundaries; one file with the `compact` preset (Pco, which must be refused); an
  `exclude_dtype` file; and an empty file. It also dumps each file's encoding tree as the
  golden metadata. The output is checked in under `tests/data/vortex/vortex_written/`.
- A 0.36-era file (`vortex.stats`) and a ≥ 0.84 file (`vortex.zoned`) are both included,
  so both stats layouts are covered.
- Our writer's output is read back with `vortex-data` in `dev/`, and row digests are
  compared.
- Negative fixtures: a Pco column, an unknown extension id, a draft-edition encoding, a
  truncated tail, and a non-zero `SegmentSpec._compression`. Each must fail naming the
  construct.
- `make q` carries the fixture tests, and `make slt` gets a `vortex` group for sign-off.
- Real-world corpus: the ClickBench `hits.vortex` produced by `scratch/ClickBench-167/*-vortex/load`.

## 8. Risks, stated

1. **The encoding surface grows each edition.** core2026.08.0 → .3 added six components in two
   months. With no forward compatibility, a file from next quarter's default writer may use a
   component we refuse. Our refusal happens at open and names the id. The cost is real, and
   accepting it is part of D0(a).
2. **The Rust source is the spec** for encoding metadata and buffer layout, so every decoder is
   read from source and pinned by fixtures. The v2 FastLanes/decimal ids (§2.7) are the known
   unknown.
3. **Two hand-written metadata codecs** (FlatBuffers and protobuf). Both are small, but both
   must tolerate unknown and appended fields.
4. **Unaligned column chunks.** Row-range assembly across columns costs slicing work that
   Parquet row groups avoid. It could dominate on wide projections. We measure it before
   tuning it.
5. **FastLanes decode speed is the crux.** A scalar decoder would make Vortex slower than our
   Parquet path. A Vortex scan slower than the rugo Parquet mirror of the same data is a
   finding, not something to tune blind.
6. **The writer is deliberately simple.** Integers get FoR + bit-packing (D2); floats and
   strings are stored plain. It produces files that are legal but larger than the reference
   writer's. If the ask is "write files as small as Vortex's own", the static writer
   is undersized and BtrBlocks becomes a separate proposal.

## 9. Phasing

- **P0 census (no engine code):** generate the §7 fixtures and dump the encoding-id
  histogram of `hits.vortex` and the synthetic set. Confirm the flat-segment framing, the v2
  ids, and the prost schemas of every encoding in the histogram. Output: the final v1
  encoding list for ratification.
  It also reads the body of `ParquetIOPipeline` (§5.1 covers only its file-scope layout).
- **P1 rugo reader:** envelope, dtype, layouts, the §2.7 v1 set, and refusals. Ships
  `read_vortex`, `read_metadata`, and CLI `info` / `schema` / `count`.
- **P2 opteryx scan, local:** format registry, read node, `VortexIOPipeline`, native Source,
  zone pruning, worker predicate, key admission, manifest stats, and the `make slt` group.
  **The acceptance measure is taken here** (below).
- **P3 remote + caches:** range fetch planning over segments, tail-read caches, C7 (D9).
- **P4 rugo writer** (§6), with read-back through `vortex-data`. Ships `write_vortex` and
  `convert`.
- **P5:** engine sink and the catalog write path, with deletes.
- **P6:** late materialisation.

Every phase ends on `make q`, and P1–P5 also on `make slt` and `make ci`.

### 9.1 P0 first findings (2026-12-10, `vortex-data` 0.97.0)

One synthetic table, 200 000 rows, 17 columns (sequential, small-range, full-range, offset,
outlier, negative, constant, run, nullable ints; two float shapes; low- and high-cardinality
strings; bool, timestamp, date, decimal), written twice: default options and
`edition="core2025.10.0"`. Read back through `vortex.open(...).scan()` and the encoding trees
counted. Small and synthetic: it shows what the writer *can* choose, not the mix in a real
file. `hits.vortex` is still to do.

Observed:
1. **The footer registry is the writer's whole registry, not the encodings the file uses.**
   The default file's tail names 44 ids including `vortex.pco`, `vortex.variant`,
   `vortex.map` and `vortex.parquet.variant`, none of which any column used. **§2.3's "any
   unknown id fails the open" would therefore refuse every default-written file.** It has to
   become: an id we do not implement is refused when a layout or array node *references* it.
   Layout ids can still be checked at open (the tree is in the tail); array encodings are
   only known per segment, so that refusal moves to the first decode of the segment.
2. **The default writer emits `vortex.onpair`** for the high-cardinality string column (9 of
   9 chunks). With `edition="core2025.10.0"` the same column is `vortex.fsst`. §1 lists
   onpair as refused; ClickBench `hits` has URL columns, so a current `hits.vortex` will very
   likely contain it → D11.
3. **The writer takes an `edition` argument**, and it changes the file: `core2025.10.0`
   wrote `vortex.stats` and no aggregate ids; default wrote `vortex.zoned` plus
   `vortex.min` / `max` / `null_count` / `nan_count` / `bounded_min` / `bounded_max`. The
   fixture set can cover both stats layouts from one pinned package version.
4. **Bit-packed arrays with patches occur** (the outlier column: `patch_indices` /
   `patch_values` children), so the reader needs patches from the start. Whether a
   patch-free array is legal on write (§6) was not answered by this run.
5. Per shape, the default choices were: small range → bitpacked; offset range → for(bitpacked);
   full range → primitive; negatives → zigzag(bitpacked); constant → constant; sequence →
   sequence; runs → dict(runend codes); nullable low-cardinality → dict(bitpacked codes +
   bool validity); decimal-like floats → alp(bitpacked); random floats → alprd; low-card
   strings → dict(bitpacked, fsst values); timestamp → datetimeparts; date → ext(for(bitpacked));
   decimal(12,2) → decimal_byte_parts. All but onpair are in the §2.7 v1 set.

### 9.2 On-disk census (2026-12-10, rugo's own parser)

`rugo/src/vortex/{flatbuf.hpp,envelope.hpp,envelope.cpp}` now parses the EOF marker,
postscript, footer, dtype, layout tree and each flat segment's array tree, from the 0.97.0
`.fbs` schemas, with the Python edge `read_vortex_metadata` / `rugo.vortex.read_metadata`.
Run over the two §9.1 files (standalone build, ASan + UBSan):

- **The on-disk ids are the v1 ids.** `fastlanes.bitpacked`, `fastlanes.for` and
  `vortex.decimal_byte_parts` appear with no `.v2`; `vortex.slice`, `vortex.shared` and
  `vortex.widen` do not appear at all. Those are in-memory names in the Python package. This
  answers the §2.7 open question for 0.97.0 default files: the file-level ids are the frozen
  ones. Whether the *metadata bytes* under those ids changed between crate versions is not
  answered by a census; each decoder's metadata is read from source when it is written.
- **Flat segment framing, confirmed** (§2.5's unverified item; `vortex-array/src/serde.rs`):
  buffers first, each preceded by its own padding, then the `Array` flatbuffer, then its
  length as a trailing little-endian u32. Buffer offsets are the running sum of padding and
  length from the start of the segment.
- **Registry vs use:** 34 array specs registered in the default file, 18 referenced; 30 and
  17 under `core2025.10.0`. (§9.1 said 44: that count included the aggregate and layout ids.)
- **Encodings referenced, default file:** primitive 62, fastlanes.bitpacked 47, constant 39,
  struct 18, fastlanes.for 12, sequence 8, dict 8, onpair 8, sparse 5, runend 4, fsst 4,
  decimal_byte_parts 4, bool 3, datetimeparts 3, alp 2, alprd 2, ext 2, zigzag 1.
  Under `core2025.10.0`: the same minus onpair, with fsst 12.
  Never referenced by either file: `fastlanes.rle`, `vortex.varbin`, `vortex.varbinview`,
  `vortex.decimal`, `vortex.masked`, `vortex.bytebool`, `vortex.zstd`, `vortex.pco`, the list
  encodings (no list column in that table).
- **No buffer was LZ4-compressed** (176 and 206 buffers, all `None`).
- **Layout shape:** `struct` → per column `zoned` (or `stats`) with two children, the data
  and a flat zone table (25 rows = ⌈200 000 / 8192⌉) → `chunked` / `dict` / `flat`. One
  column (the constant) was a bare `flat` with no zone table: the reader cannot assume every
  column has one.
- **One 64 KiB tail read covered footer, dtype and layout** for both 8 MiB files.
- Robustness: 600 random corruptions of the last 9 KiB of a file under the sanitizers — 394
  refused by name, 206 still parsed, none crashed. Nesting is capped at 64 levels and each
  tree is given a node budget from its message size, because FlatBuffers lets two offsets
  share one table.

Changed from §7: there are no checked-in fixture files and no `dev/vortex_fixtures.py`. The
tests write their files at test time with the pinned `vortex-data`, as the ORC tests do with
pyarrow (`tests/rugo/test_vortex_metadata.py`).

Build status (2026-12-10): built with `make c`; `tests/rugo/test_vortex_metadata.py` passes
(30 tests, both editions); `make q` passes; `make slt` passes (exit 0). `make ci` does **not** pass. Rerun
16:10–16:13 after a rebuild, on a tree no source file changed in during the run: 22 090
passed, 1 failed, and the opteryx-iceberg half still never started (make stops at the first
failing step). The failure is
`tests/storage/test_permissions_capability.py::test_each_statement_asks_for_its_own_action[DROP STATISTICS ws.t]`
— the parser now requires `DROP STATISTICS ON <table>` and the test sends the old form. That
test file was modified before this work began and is not part of it. So this step is **not
signed off** until that test is settled and the iceberg half has run.

### 9.3 First decoders (2026-12-10)

`rugo/src/vortex/decode.{hpp,cpp}` and `proto.hpp` decode a row range of one top-level column
straight into Draken buffers, carried by the ORC/Avro `AvroColumn`; `rugo.vortex.read_vortex`
returns batches of `rows_per_batch` rows (default 65 536, eight zones) in which every column
covers the same rows. Each array node decodes rows `[b, e)` of itself into the caller's buffer
at a row position; FoR and zigzag decode their child in place, then transform it. Formats were
read from the 0.97.0 source (files named at the top of `decode.cpp`) and the FastLanes 0.8.3
crate.

Implemented: layouts `struct`, `zoned` / `stats` (data child only; no pruning yet), `chunked`,
`flat`; arrays `primitive`, `constant`, `bool`, `ext`, `masked`, `sequence`, `zigzag`,
`fastlanes.for`, `fastlanes.bitpacked` (v1 id, with patches). Column types: integers of every
width, f32 / f64, bool, `vortex.date` in i32 days → DATE32, `vortex.timestamp` in µs with no
zone or `UTC` → TIMESTAMP64. Everything else is refused by name, at decode.

Facts established here, beyond §2:
- An array node stores neither its dtype nor its length: the parent supplies both. So a
  decoder is always entered from its parent, never standalone.
- The FastLanes block is 1024 values in `1024 / T_BITS` interleaved lanes; for a fixed row the
  lanes are contiguous in both the packed input and the output, so the inner loop is a
  straight load / shift / mask / store per lane. `unpack_block<T, W>` is instantiated for
  every width 0..T_BITS of u8 / u16 / u32 / u64 and chosen once per array.
- Patch indices are positions in the unsliced array (`index - patches.offset`), strictly
  increasing; the chunk-offset child is an index the reader may ignore.
- `vortex.masked` (non-nullable child plus a validity child) appears on small nullable arrays;
  it was not in the §9.1 census but the writer emits it.
- Extension metadata (observed, pinned by tests): byte 0 is the time unit, 0 ns, 1 µs, 2 ms,
  3 s, 4 days; a timestamp follows it with a u16 zone-name length and the name.

Tests: `tests/rugo/test_vortex_reader.py` writes a 50 000-row, 19-column table under both
editions and compares every implemented column with what `vortex-data` reads back, at batch
sizes 65 536, 8 192, 1 000, 1 023 and 7 (the last for patch and validity edges); columns the
reader does not implement must be refused with "is not implemented yet". Refused in that
table today: `vortex.alp`, `vortex.alprd` (floats), `vortex.datetimeparts` (regular
timestamps), and utf8. `make q` passes.

Not done, and not claimed: no zone pruning; patches are re-decoded and walked in full for every range
that touches their array (shortcut, noted in the code); `make slt` / `make ci` not run for
this step.

### 9.4 The bit-unpack kernel, measured (2026-12-10, Apple M5 Pro, one core, on AC)

`dev/bench_vortex_unpack.cpp` times `rugo/src/vortex/fastlanes.hpp` per lane type and bit
width: in cache (8 blocks reused), streaming (64 MiB of output), against a per-value scalar
decoder of the same layout and against `memcpy` of the output bytes. Each width is first
checked against the scalar decoder. Medians of 9 (in cache) and 5 (streaming) runs; one
process, not interleaved; a Spotify helper held about one core throughout.

The first kernel (scalar loops, left to the compiler) vectorised for u8 / u16 only. Clang
fully unrolled the 32- and 16-lane rows of u32 / u64 before its vectoriser ran and emitted
scalar loads, shifts and stores; full-width (`W = T_BITS`) copies were scalar for every type.
The kernel now writes the vectorisation out: rows are compile-time (every shift and mask an
immediate), lanes are 16-byte GCC/Clang vector-extension registers (NEON here, SSE on x86;
no intrinsics). Disassembly of u32 W=7, u64 W=13 and u16 W=16: straight-line `ldr q` /
`ushr` / `and` / `str q`, no scalar loads, no branches.

| ns per value | before (in cache) | after (in cache) | after (streaming) | memcpy |
|---|---|---|---|---|
| u8, W 1–8 | 0.008–0.010 | 0.008–0.010 | 0.016–0.019 | 0.015 |
| u16, W 1–15 | 0.023–0.038 | 0.017–0.028 | 0.034–0.043 | 0.031–0.034 |
| u16, W 16 | 0.122 | 0.016 | 0.041 | 0.032 |
| u32, W 1–31 | 0.081–0.132 | 0.033–0.043 | 0.066–0.084 | 0.061–0.067 |
| u32, W 32 | 0.127 | 0.033 | 0.082 | 0.061 |
| u64, W 1–63 | 0.132–0.219 | 0.067–0.088 | 0.131–0.175 | 0.121–0.128 |
| u64, W 64 | 0.127 | 0.069 | 0.171 | 0.123 |

So in cache every type now unpacks at 90–120 GB/s of output, and streaming is within
1.0–1.4x of copying the output bytes: the kernel is memory-bound, not compute-bound. The
scalar per-value decoder is 10–77x slower. Cost: the fully unrolled instantiations add
739 KB to `rugo_native.so` (4.75 → 5.48 MB).

What this does not show: x86 (AVX2 would want 32-byte registers; the build's flags decide
what SSE/AVX the vector extension lowers to, not checked), a comparison with the Rust
FastLanes crate or with rugo's Parquet bit-unpack, and any end-to-end scan time. Those are
the measures that answer §8 risk 5; this one only rules out the kernel as the bottleneck.

### 9.5 Floats and strings (2026-12-10)

Added to `rugo/src/vortex/decode.cpp`: arrays `vortex.alp`, `vortex.alprd`, `vortex.dict`,
`vortex.sparse`, `vortex.runend`, `vortex.varbinview`, `vortex.varbin`, `vortex.fsst`,
`vortex.onpair`; the `vortex.dict` layout; utf8 → VARCHAR and binary → VARBINARY columns.
Formats read from the 0.97.0 source and the crates it calls: alp 0.0.6 (spiraldb/alp),
fsst-rs (spiraldb/fsst, escape code 255), onpair 0.4.1 (spiraldb/onpair).

- **ALP** is `(float)encoded × F10[f] × IF10[e]`, multiplied in that order with the crate's
  literal tables; **ALP-RD** is `(dict[left_code] << right_bit_width) | right`, patches
  replacing the left bits. Both are bit-exact against `vortex-data`, including NaN, ±infinity
  and `-0.0`.
- **Strings** are materialised into Draken slots and an arena. FSST and OnPair decode a
  range's codes as one contiguous run (fixed 8- / 16-byte copies from a padded table), then
  cut it into rows by the stored uncompressed lengths; bytes written must equal the stored
  total. A short row's bytes stay in the arena unused (its slot is inline).
- **Dict and run-end** expand through one gather: each dictionary value is placed in the
  arena once and rows copy its slot. No dict or run shape reaches Draken yet (§5.2 wants the
  dict shape; that comes with the scan Source and once-per-file value decoding).
- **Bug found and fixed:** proto3 omits a field at its default, and a ptype field's default is
  0 = `u8`. The first draft defaulted several to `u32`/`u16` or required them present, which
  misread or refused arrays whose offsets, codes or patch indices are `u8`. Every ptype field
  now defaults to `u8`.

Tests: `tests/rugo/test_vortex_strings_floats.py` (16 columns: floats with nulls and special
values, low- and high-cardinality strings, nullable, mostly-null, all-null, constant, empty,
non-ASCII, binary; floats compared bit for bit; guards that the table still lands on every
encoding above). `test_vortex_reader.py` now requires floats and strings too; its refusal
canary is regular timestamps (`vortex.datetimeparts`, not implemented). All Vortex tests:
304 passed.

**Against the reference decoders** (`dev/bench_vortex_read.py`, 1M rows, one thread each,
arms alternated, median of 7; rugo's arm includes wrapping into Draken vectors, the
reference's ends at a zero-copy Arrow table):

| column | encoding | rugo ms | vortex-data ms | ratio |
|---|---|---|---|---|
| int_small | bitpacked | 0.2 | 0.8 | 0.27 |
| int_offset | FoR + bitpacked | 0.3 | 0.7 | 0.46 |
| int_nulls | bitpacked + validity | 0.2 | 0.8 | 0.25 |
| price_alp | ALP | 0.3 | 0.8 | 0.42 |
| rand_alprd | ALP-RD | 0.8 | 1.0 | 0.79 |
| date | ext(FoR) | 0.2 | 0.4 | 0.47 |
| word_dict | dict layout, short strings | 1.0 | 0.6 | 1.58 |
| url | OnPair | 6.5 | 5.7 | 1.14 |

The string rows were 4.6x and 6.5x before profiling-led fixes: decode into the arena as one
run, codes at their stored width, a 32-bit token table, the range check folded into the
gather, unzeroed slots. What remains in rugo's string arm includes the Python edge
(`draken_vector_own_string` zeroes a new block and copies every slot into it), which the
engine scan Source will not use; that share was not measured separately after the last fix.

### 9.6 Sign-off (2026-12-10, after §9.5)

`make q` exit 0; `make slt` exit 0; `make ci` exit 0 (22 091 passed, then opteryx-iceberg 348
passed); no source file changed during the runs. **`make ci` does not run any Vortex test:**
`pyproject.toml` lists `rugo` in `norecursedirs`, so `pytest tests` skips `tests/rugo/`. The
Vortex tests run under `make rt`: 3 882 passed, 52 skipped (the Vortex files' 356 collected
tests among them). Whether `tests/rugo/` belongs in `make ci` is the architect's call, not
changed here.

### 9.7 D8a done: the shared scan header (2026-12-10)

`rugo/src/parquet/io_pipeline.hpp` lines 95–836 (MappingReaper, the spin-then-block helpers,
LocalFileTable, PoolSink, DirectKind, ColumnOut, MorselRef, Pass1Pred, KeyAdmission, the
pass-1 view and predicate helpers, morsel_take_direct / morsel_take_string) moved verbatim to
`rugo/src/_scan_common.hpp`, which `io_pipeline.hpp` includes where the block was. Checked:
the moved text is byte-identical, and preprocessing a file that includes `io_pipeline.hpp`
before and after gives token streams that differ only by `}` `namespace rugo {` around the
include (the namespace closed and reopened), so no generated code changes.
`MorselRef::rg_idx` is renamed `unit_idx` (the shared header, its Cython declaration in
`pool_reader.pxd`, and every reader: `io_pipeline.hpp`, the Parquet, latmat and sorted-merge
Sources, `pool_reader.pyx`); Parquet-internal `rg_idx` names, including the `'rg_idx'` keys of
dicts returned to Python, are unchanged. Rebuilt with no compile errors; `make q` passes. Not
done: the A/B benchmark D8a asked for (the token diff shows no code changed).

### 9.8 Scan mechanism ruled (2026-12-10)

The engine has two scan-predicate mechanisms: Parquet's (the optimizer pushes predicates into
the scan, plan-time statistics pruning, worker-side `Pass1Pred`, `MorselRef`/`ColumnOut`
through `NativeScanColumnBuilder`, LIMIT / top-N / key admission) and ORC/Avro's (the
compiler fuses the Filter above the scan into a two-pass prefilter, C++ prune terms, own decode
pool, `AvroColumn` through the ORC/Avro column builder). **Ruled: Vortex takes Parquet's.**
The architect's reason: "vortex is a performance format, orc is a compliance format." The
first landing includes predicates (§9.7 question, ruled "include predicates"): optimizer
pushdown with a Vortex `can_push`, zone pruning, and the worker-side predicate.

Build sequence for that first landing (local files; remote, caches, LIMIT / top-N, key
admission and late materialisation come after):

1. **rugo scan core** (`rugo/src/vortex/scan.hpp`): files mapped through the shared
   `LocalFileTable`, tails parsed once, units of work = (file, row range) on the 8 192-row
   grid, and a thread-safe `decode_unit` that fills a `MorselRef` with one `ColumnOut` per
   projected column. The decoder's buffers move into `ColumnOut` with no copy: integers at
   their exact width (`DK_INT8`…`DK_UINT64`), floats, bool (positional LSB-first bits, as
   `DK_BOOL`), strings (`DK_VARCHAR` slots + arena); DATE / TIMESTAMP as `DK_INT32` /
   `DK_INT64` with the plan's `logical_coerce`, as Parquet does.
2. **`NativeVortexScanSource`**, inheriting `NativeScanColumnBuilder`: engine workers claim
   units and decode inline (Parquet's measured behaviour: decode parallelism tracks the engine
   pool), build columns, apply the pushed predicate as the Source's prefilter, emit.
3. **Planner**: `SCAN_READERS[VORTEX]`, schema from the first file's dtype, a read node,
   `FileSystemTable.can_push` accepting Vortex, and the compile step. Every pushed predicate
   is armed as the Source's prefilter, or the compile fails: a pushed predicate is never dropped.
4. **Zone pruning**: the zone table decoded per column (`vortex.stats` and `vortex.zoned`),
   pushed comparisons tested against it at plan time, units no zone can satisfy dropped before
   any data is read. Float zones follow IEEE semantics with `nan_count`.
5. Tests against the Parquet results of the same rows; `make q`, `make slt`, `make ci`.

### 9.9 The engine scan, first landing (2026-12-10): steps 1-3 of §9.8 built

- `rugo/src/vortex/scan.{hpp,cpp}`: `VortexScan` maps each file through the shared
  `LocalFileTable`, parses its tail once, checks every projected column is present with the
  first file's type (refusing by name otherwise), and cuts the scan into 65 536-row units;
  `decode_unit` fills a `MorselRef` with one `ColumnOut` per column by moving the decoder's
  buffers (exact-width integer kinds, floats, `DK_BOOL`, `DK_VARCHAR`; DATE / TIMESTAMP as
  `DK_INT32` / `DK_INT64` retagged by the plan's `logical_coerce`).
- `src/cpp/engine/native_vortex_scan_source.hpp`: `NativeVortexScanSource : Source,
  NativeScanColumnBuilder`; workers claim units off an atomic counter and decode inline;
  COUNT(*) without a predicate emits row counts and decodes nothing. Compiled into
  `_operators` (setup.py) along with the Vortex decoders.
- Planning: `SCAN_READERS[VORTEX]`, `VortexReadNode` (planning only, local files only),
  schema from the first file's tail through `rugo.rugo_native.read_vortex_columns` (the
  decoder's own type decision, `rugo::vortex::column_draken_type`, so bind and execution
  cannot disagree), `FileSystemTable.can_push` accepting Vortex (the generic gate, as Parquet).
- Compile (`_compile_vortex_scan`): the read set is the projection plus predicate-only
  columns; the pushed predicate runs as Parquet's relocated native `ExprFilter` directly after
  the Source, then a `Select` narrows to the projection; an unlowerable predicate refuses the
  scan (as Parquet). A first draft ran the predicate inside the Source; it was removed rather
  than kept beside the relocated filter.
- Also: `vortex.datetimeparts` (how the default writer stores ordinary timestamps), and the
  `.vortex` schema guard in `FileSystemTable` now has a real branch.

Tests: `tests/unit/connectors/test_vortex_folder_dataset.py` runs 14 queries (projection,
COUNT(*), equality / range / IN / LIKE / IS NULL / OR / BETWEEN on int, float, string, bool,
date and timestamp columns, GROUP BY) over a folder of three reference-written `.vortex`
files and over a Parquet folder of the same rows, and requires identical answers through
`NativeVortexScanSource`; plus pushdown telemetry, mixed-format refusal, non-data files, a
type change across files, an undecodable column named at bind, a corrupt first file. All
Vortex tests: 330 passed.

Not yet: zone pruning (§9.8 step 4 - no data is skipped), the worker-side predicate (decode
the predicate's columns first), LIMIT / top-N, key admission, remote files, dict shapes
reaching Draken, decimals (`vortex.decimal_byte_parts`).

### 9.10 First ClickBench run (2026-12-10, run by the architect)

`make clickbench-vortex` over `scratch/hits_vortex` (the 8 rugo-split files converted by
`vortex-data` 0.97.0's default writer: 14 GiB, against 9.3 GiB for the rugo Parquet it came
from). Results `tests/performance/clickbench/opteryx/results/FULL_SPLIT_VORTEX/0e7e2b1d-20261210T202353.csv`,
compared with the newest rugo Parquet run (`FULL_SPLIT_RUGO_262K/b98d2524-20261209T232813.csv`,
the day before; not interleaved, so per-query ratios carry machine drift).

- **All 43 queries completed, 215 of 215 runs.** The scan is functionally complete for ClickBench.
- Best-of-runs sum 30.4 s against 4.0 s; geomean ratio 5.7x (range 1.0x-551x). The
  architect's reading: about 10x slower, accepted as the starting point.
- Q23 alone is 19.1 s of the 30.4 (551x): `SELECT * ... WHERE URL LIKE '%google%' ORDER BY
  EventTime LIMIT 10`.
- Next worst: Q17 69x (GROUP BY UserID, SearchPhrase LIMIT 10), Q06 51x (MIN/MAX EventDate),
  Q38 47x and Q37 42x (CounterID = 62 plus a date range).

Each worst query lines up with a Parquet capability this first landing does not have. That
is an observation from the query shapes, not a profile; none of these has been profiled:
- Q23: late materialisation / top-N (Parquet decodes the sort and predicate columns first,
  then 10 rows of the rest; Vortex decodes all 105 columns of every row).
- Q06: answering MIN/MAX from statistics (Parquet's footer; Vortex has zone tables).
- Q37 / Q38: zone pruning (§9.8 step 4), very selective predicates.
- Q17: not obvious from the shape.

### 9.11 Zone pruning (§9.8 step 4)

The default writer wraps each column in `vortex.zoned`: child 0 the data, child 1 a zone table
with one row per `zone_len` (8192) rows. The layout metadata is a version byte (1) and
`ZonedMetadataProto {1: zone_len, 2: repeated AggregateFn {1: id, 2: options}}`; the zone
table is one `vortex.flat` holding a non-nullable `vortex.struct` array with one field per
aggregate, in that order. The writer records `vortex.min`, `vortex.max` and
`vortex.null_count` (plus `vortex.nan_count` on floats); strings get `vortex.bounded_min` /
`vortex.bounded_max` (a struct of a 64-byte bound and an `unknown` flag) instead. Min and max
are the column's dtype, nullable: null for a zone with no non-null value.

- `rugo::vortex::column_zone_bounds` reads min and max as stored int64 for integer (not u64),
  DATE32 and TIMESTAMP64 columns. Other kinds, and other layouts, have no bounds: no term.
- The compiler builds `(column, op, [stored int64])` terms from the pushed predicate with the
  Parquet extractor (`extract_predicate_stats`), the ORC term shape: Eq, NotEq, Gt, GtEq, Lt,
  LtEq, InList, and BETWEEN as two terms.
- `VortexScan` tests every term per zone at plan time, intersects the surviving row ranges per
  file and cuts units from them. A zone with no non-null value passes no comparison. The
  relocated filter still runs the whole predicate, so pruning only ever drops rows the filter
  would drop.
- `parquet_rows_before_filter` reports the rows left to read.
- Not done: string bounds, floats (NaN), the older edition's `vortex.stats` zone table (read
  it with the writer, P4), answering MIN/MAX from zone bounds (Q06), a zone table stored as
  other than one flat segment (refused by name).
- Checked: an equality on each of the 77 integer, date and timestamp columns of the converted
  tiny ClickBench file answers as Parquet does; tests in `tests/unit/connectors/test_vortex_folder_dataset.py`.
- ClickBench after pruning (architect's run, `FULL_SPLIT_VORTEX/0e7e2b1d-20261210T205859.csv`, 43/43
  OK): geomean vs rugo Parquet 5.7x -> 3.3x, sum 30.4 s -> 25.7 s (Parquet 4.0 s); no query
  slower. Q36-Q42 fell 10-35x (Q38 348 -> 10 ms, Q37 276 -> 10, Q39 637 -> 26). Still worst:
  Q23 483x, Q17 62x, Q06 45x, Q02 25x, Q24 22x, Q26 21x.

### 9.12 Writing for read speed (proposal)

Status: item 1 of §9.12.9 is built and measured (§9.12.10). With dict and datetimeparts, the
files are 1.6× the reference's (22.4 GiB against 13.6 GiB), and the string-grouping queries Q36, Q38 and Q39 are
23–30% slower until dict shapes reach Draken. The rest is a proposal.
Date: 2026-12-10. This section revises the writer design in §6 where the two differ, and it
says so at each point. Query numbers are the 0-based ClickBench numbers used in §9.10 and §9.11.

Provenance tags:
- **[S]** read from the `vortex-data` 0.97.0 source tarball. Where a tag older than 0.97.0 was
  read, it is named.
- **[P]** observed in this session by probing files that `vortex-data` 0.97.0 wrote: a
  300 000-row table (sequential int64, random int64 below 1000, 50-value strings, random URLs),
  written with `edition="core2025.10.0"` and with the default edition, then parsed with
  `rugo.vortex.read_metadata` and by hand from the postscript.
- **[C]** read from code in this repository.
- **[L]** a lesson recorded in `docs/PARQUET_WRITE_FOR_READ_SPEED.md`, `skene/BENCHMARKS.md`,
  `skene/FORMAT_v2.md` or the blog.
- **[I]** inference, not checked.

**The rule this section is held to.** On 2026-10-23 a day of Parquet-writer statistics
(`encoding_stats`, `size_statistics`, file NDV, truncated bounds) was built and landed. The
read A/B afterwards came out at 1.002, and the footers were 13.6% *bigger*, because two of the
sections had no reader consumer. So in this section:
- every proposal names the consumer that reads it, and the purpose metric it must move;
- a stat with no consumer is either not proposed or marked **needs consumer first**;
- the writer is not "done" until the purpose metric has been measured against a baseline arm.
  The baseline for every item is the same rows written by `vortex-data` 0.97.0 at
  `edition="core2025.10.0"`, so each item is scored against what the reference writer would
  give us at the same floor.

#### 9.12.1 Q1: can the manifest be filled from the tail alone?

**Yes.** This needs no new format work: it is in the floor edition.
- [S] `vortex-file/flatbuffers/vortex-file/footer.fbs`: `Postscript { dtype, layout,
  statistics, footer, metadata }`, and `FileStatistics { field_stats: [ArrayStats], … }`. Then
  come the appended aggregate fields (`aggregate_specs`, `aggregate_sets`, `entry_sets`,
  `partials`), which only newer readers use.
  - The `statistics` postscript segment exists from 0.29.0. It is in the 0.36 order (dtype,
    layout, statistics, footer) and in 0.54.
  - A 0.54 reader sees `field_stats` and ignores the appended fields under FlatBuffers rules
    [I].
  - Readers require `field_stats` to have exactly one entry per top-level field
    (`footer/file_statistics.rs`, `vortex_ensure_eq!`).
- [S] The writer defaults are `write_legacy_statistics: true` and
  `write_nested_statistics: false` (`vortex-file/src/writer.rs`). Editions before the
  aggregates, such as `core2025.10.0`, "get the legacy statistics only".
  - The values come from `default_aggregate_fns`: max, min, null_count, nan_count,
    uncompressed_size_in_bytes.
  - Utf8/Binary bounds are capped at 64 bytes and marked Inexact.
  - Sum is deliberately left out "until the footer records the overflow-aware `SumV2`".
  - is_sorted, is_strict_sorted and is_constant are never written.
- [P] Both probe files carry a 368-byte statistics segment for 4 columns:
  - integers: min and max with precision Exact, null_count, and uncompressed size;
  - strings: whole min and max values (the URLs were under 64 bytes, so nothing was cut) with
    no precision flag.
  - `rugo/src/vortex/envelope.*` does not parse this segment today [C].
- [S] Reference readers prune whole files with it: `VortexFile::can_prune` (`file.rs`), the
  DuckDB integration, and DataFusion behind `scan_v2`.

So the cheapest standard way to get file-level min, max and null count is the one that already
exists. The tail read we already do (§2.1: one 64 KiB read covers postscript, footer, dtype and
layout) also covers `field_stats`. We read it for foreign files and write it for ours. Reading
the zone tables to fold them into file bounds is the fallback, for a file that has no statistics
segment.

#### 9.12.2 What our writer puts in the file tail

**W1. Write `FileStatistics.field_stats` for every top-level column.**
- Contents:
  - min and max, Exact, for integers, DATE32, TIMESTAMP64, decimal, bool and float. Floats are
    over non-NaN values, with `nan_count` beside them.
  - Strings get a bound cut to at most 64 bytes, marked Inexact. This is the same cap as the
    reference, and shorter values are written whole.
  - null_count for every column.
- Consumers. All are built, but they are fed by Parquet footers only; `_native_manifest` in
  `filesystem_connector.py` has no Vortex branch [C]. Another session is building the Vortex
  manifest statistics now. This item is what our files hand to that reader.
  - Manifest pruning (`Manifest.prune_files`).
  - `statistics_only_response` (MIN/MAX of DATE, INTEGER and TIMESTAMP columns).
  - `GroupLimitKeyBound` file level (`Manifest.file_value_bounds`).
  - Top-N manifest pruning.
  - LIMIT file pruning, which needs only the root `row_count`, already in the tail.
- Purpose metric:
  - Q06 (`MIN/MAX(EventDate)`, 45x Parquet in §9.11) goes to statistics-answered, local and
    remote.
  - Q17 (`GROUP BY UserID, SearchPhrase LIMIT 10`, 62x) should prune at file level where
    there are enough files (canon split); see W3 for the single-file case.
  - Bind time stays one tail read per file.
- Cost: on the order of 40 bytes per numeric column per file, and up to about 140 bytes per
  string column. That is per file, not per zone, so the Parquet footer-diet problem (§P6 of
  the Parquet doc: per-chunk strings × hundreds of row groups) does not arise.

**W2. Write an exact integer `sum` in `field_stats` (standard ArrayStats slot): needs a check first.**
- The slot exists in the floor (`array.fbs`: `sum`) [S].
- The consumer exists: manifest `sums_hi/lo` → `Manifest.get_total_sum` →
  `statistics_only_response` SUM/AVG [C]. It is ruled for integers of every width.
- The reference writer does not write sum, because of overflow [S]. We would write it only
  when the exact sum fits the dtype Vortex assigns to an integer sum. Our reader trusts it only
  from a rugo writer (user metadata `writer`, §6), as Parquet's `rugo.sum` is trusted only from
  rugo.
- To check before building: Vortex's sum dtype per integer ptype, and that `vortex-data` 0.97.0
  and a 0.54-era reader read such a file without error. Not read: the sum dtype mapping is in
  `vortex-array` stats compute, not in the files read for this section.
- Purpose metric: Q02, Q03 and Q29 (SUM/AVG over integer columns; on Parquet these are answered
  from `rugo.sum`, as the 2026-11-22 Iceberg post records) go from scan to statistics-answered,
  local and remote.

**W3. Zone tables: `vortex.stats`, 8192-row zones, stats chosen per type by consumer.**
- [S] Layout metadata is a u32 zone length plus a bitset indexed by the `Stat` id:
  IsConstant 0, IsSorted 1, IsStrictSorted 2, Max 3, Min 4, Sum 5, NullCount 6,
  UncompressedSize 7, NaNCount 8.
  - [P] The reference's `core2025.10.0` file has `00 20 00 00 | 58 00` = zone length 8192, with
    bits 3, 4 and 6 set (Max, Min, NullCount; NaNCount is dropped because it is null in every
    zone of a non-float column).
- [S] Zone table: one nullable column per stat, in Stat order. Min and max are each followed by
  a non-nullable `*_is_truncated` bool. Strings are cut to 64 bytes.
  - The 0.97 legacy writer records Max, Min, NullCount and NaNCount. The 0.54 writer recorded
    Sum as well.
  - Readers turn the table into aggregates and drop IsConstant, IsSorted and IsStrictSorted
    (`stat_aggregate_fn` returns None). So those three bits buy nothing in any reader, ours
    included unless we write a reader for them.
- The §6 open question is answered: `vortex.stats` does carry truncated string bounds (cut to
  64 bytes, flagged truncated). String zone pruning over our files therefore loses nothing
  against `vortex.zoned`'s `bounded_min`/`bounded_max`.
- What to write, per column type:

| type | stats | consumer | status of consumer |
|---|---|---|---|
| int, DATE32, TIMESTAMP64 (via FoR i64, below) | Min, Max, NullCount | `column_zone_bounds` → `VortexScan` zone pruning | built for `vortex.zoned` only; `vortex.stats` is "read it with the writer (P4)" (`decode.hpp`) [C], so it must land with the writer |
| float | Min, Max, NullCount, NaNCount | zone pruning with IEEE semantics (§5.2) | **needs consumer first**: `column_zone_bounds` has no float branch [C] |
| string | Min, Max (≤ 64 B, truncated flag), NullCount | string zone pruning | **needs consumer first** ("Not done: string bounds", §9.11), and see below |
| bool | NullCount | none found | not proposed beyond what the layout needs |
| int (opt.) | Sum | per-unit statistics coverage (the Parquet `parquet_stats_coverage.hpp` analogue: COUNT/MIN/MAX/SUM WHERE range, answered per unit) | **needs consumer first**: no Vortex coverage path exists |

- Why strings are held back: skene measured string min/max and zone maps rejecting 0.0–0.6% on
  real unclustered corpora [L] (`skene/BENCHMARKS.md`, "What each index structure actually
  prunes"). The reference's URL zone table was 3 140 bytes against 248–668 bytes for the integer
  ones (37 zones) [P].
  - Default proposed: string zone tables are written, because the reference writes them and
    their cost is small next to the data. But string pruning is not claimed as a gain until the
    consumer exists, and it is measured on a clustered string column. This is a perf default,
    not a ruling (PERFNOTPOLICY).
  - Leaving the zone table off a column is legal: the reference writes a bare `flat` for a
    constant column [P] (§9.2).
- Purpose metric:
  - Q36–Q42 (CounterID = 62 plus date ranges) must stay at the §9.11 numbers (Q37 and Q38 about
    10 ms) on rugo-written files. Today they get that from reference-written `vortex.zoned`.
  - `parquet_rows_before_filter` on those queries must equal the reference file's.
  - Local first, then remote GETs.
- Zone length stays 8192:
  - it is the reference's, and the only grid every reader expects;
  - Q36–Q42 fell 10–35x at it (§9.11);
  - 8 zones make one 65 536-row unit (W5), so zone ranges never split a unit unevenly.
- Also from the zone tables: `GroupLimitKeyBound`'s row-group layer. It calls
  `connector.row_group_key_bounds`, and `supports_row_group_key_bounds` is PARQUET/SKENE only
  [C]. Zone min/max per unit are the witnesses it needs, which is **needs consumer first**:
  a Vortex `row_group_key_bounds` over the zone tables. Purpose metric: Q17 on a single-file or
  few-file Vortex table. On Parquet that layer took canon-single Q17 from 382 to 5 ms (memory
  `group_limit_key_bound_rule_2026_09_30`).

**W4. Zone tables sit together, after the data, immediately before the tail.**
- [S][P] This is where the reference puts them. Segments reach the file in sequence order; each
  column's zone table is sequenced after that column's data; and with one write call all four
  zone tables were the last four segments before the dtype/layout/statistics/footer
  flatbuffers.
- We write them contiguous, in schema order, right before the tail. Then:
  - locally, plan-time pruning touches one region of the mapping;
  - remotely, the zone tables of a query's predicate columns are one coalesced range GET per
    file, issued with the tail read when the file is small enough that a suffix read covers
    them.
- Size check [I]: about 1 526 zones per column for a 12.5 M-row hits file. At the probe's
  ~7–18 B per zone for integers and ~85 B per zone for URLs, that is roughly 2–4 MiB of zone
  tables per file over 105 columns. That is the same class as the 6.2 MiB Parquet footer per
  4 GiB file at 64k row groups (§1.1 of the Parquet doc), so a fixed 64 KiB tail read will not
  cover them. The reader fetches only the predicate columns' tables. This mirrors Parquet's
  `footer_suffix_bytes` rule (clamp(size/256, 64 KiB, 8 MiB)), which was measured to cut bind
  time from 14.0 to 1.7 s on remote ClickBench Q38 [L].
- Purpose metric: remote bind-plus-prune time and GET count on Q36–Q42, rugo file against
  reference file, over `dev/throttle_server.py`.

#### 9.12.3 Q3: chunk size, segment order, alignment to scan units

**W5. One chunk per column per 65 536 rows, aligned across columns.** This revises §6's "one
chunk per `write()` batch, split at a byte ceiling".
- [P] The reference cuts chunks by bytes, per column: 131 072-row chunks for the integer columns
  (~164 KB each) and 24 576-row chunks for URLs (~315 KB each). So chunk boundaries differ
  between columns and from our 65 536-row scan units.
- [C] `VortexScan::decode_unit` decodes rows [b, e) of every chunk that overlaps the unit.
  Patches are re-walked in full for every range that touches their array (the §9.3 shortcut),
  and a unit cut from pruned ranges started wherever the kept range started.
  - Fixed 2026-12-22: units are cut on the file's 65 536-row grid. Before, all 12 units Q36–Q39
    keep in our files straddled two chunks, and each decoded both chunks' whole dictionaries.
    Old → new, medians of 15 interleaved rounds: Q36 14.3 → 12.1 ms, Q38 9.7 → 8.0, Q39
    28.9 → 25.6; Q37 and Q40–Q42 within 2%; reference-written files unchanged within 2%.
- With chunk = unit = 8 zones:
  - each unit decodes exactly one flat segment per column, with no slice and no shared-chunk
    redecode;
  - pruning drops whole chunks, and a partly kept unit still lands on zone boundaries;
  - a chunk's per-array `ArrayStats` describe exactly one unit (W8).
  - This is the Parquet rule that won on TPC-H: 64k row groups, the engine's morsel size
    [L] (`2026-10-06-grouped-parquet-layout.md`: 8k–32k lose to per-morsel cost, 256k
    +4.7%).
- Legal: chunk sizes are the writer's choice, and §6 already noted that aligned chunks are legal
  for Vortex.
- Purpose metric:
  - local ClickBench suite, rugo-written file against the reference file of the same rows,
    per query and interleaved;
  - expected to be neutral to faster on wide projections (Q23, Q24, `SELECT *` shapes);
  - and the per-unit decode CPU on the projection-heavy queries.
  - This is [I] until measured; §8 risk 4 (unaligned chunk assembly) is the hypothesis it
    tests.

**W6. Segment order: column-major inside blocks of 4 units (262 144 rows).**
- Within a block, each column's 4 chunk segments are adjacent; blocks follow each other; zone
  tables and tail at the end (W4).
- This is the Parquet grouped layout:
  - 64k row groups row-major cost 3.56x the GETs of 256k;
  - blocks of 4 cost 5.8% fewer than 256k [L];
  - blocks of 16 and 64 were measured on the fleet regime and not adopted (§4.5 of the Parquet
    doc: wide tables lose, and a block is fetched whole before any of it decodes);
  - per-column block sizes were built and measured, and stay off (§4.6–§4.7 there).
- Locally, layout was invisible on Parquet (±0.2%) [L]. So this is a remote item; the local mmap
  path gains nothing from it and loses nothing.
- Segments are addressed by offset in `segment_specs`, so any order is legal to every reader [S].
- The reference writer orders by sequence id per column [S]. That gives whole-file column-major
  when it can buffer, which is not memory-bounded for a streaming sink [I].
- Vortex's own case for ~1 MiB segments (§2.6) is S3 request sizing. Blocks of 4 give the same
  effect by placement, without changing the 65 536-row chunk.
- Purpose metric: remote ClickBench over `throttle_server`, GETs and wall per query, rugo
  file at blocks of 4 against the same file at blocks of 1. Expect fewer GETs on narrow
  projections and neutral on wide ones, as Parquet measured.

**W7. File size and rows per file: follow the Parquet rulings** (4 GiB files; row groups, here
units, per file in the hundreds). [I] Nothing Vortex-specific changes the reasons: footer and
zone-table bytes scale with units per file, as Parquet footers scale with row groups.

#### 9.12.4 Q4: encodings, chosen by decode cost

From §9.5 (rugo against `vortex-data`, one thread): integers, dates and ALP decode 2–4x faster in
rugo; ALP-RD 1.25x faster; dict strings 1.58x slower and OnPair 1.14x slower. Both string arms
include the Python-edge copy the scan does not pay.

| column | write | why (decode cost / bytes) | consumer or check |
|---|---|---|---|
| int, int-backed decimal | `fastlanes.for(fastlanes.bitpacked)`, width from the chunk min/max, no patches (D2, ruled) | fastest decoder we have (§9.4: within 1.0–1.4x of memcpy) | none beyond the decoder |
| DATE32 | `ext(date)` over FoR + bitpacked i32 | same | |
| TIMESTAMP64 | `ext(timestamp)` over FoR + bitpacked i64, **not** `vortex.datetimeparts` | the reference default writes datetimeparts [§9.1], a three-child decode plus a combine; FoR i64 decodes as an integer and keeps `column_zone_bounds`' int64 path [I] | Q23/Q24 (`ORDER BY EventTime`) decode time |
| constant chunk | `vortex.constant` | no data bytes; reaches Draken as the constant shape (§5.2) | |
| strictly sequential int (`max − min = n − 1`, strict sorted) | `vortex.sequence` (core2025.06.0, inside the floor) | no data bytes; the decoder exists (§9.3) | optional; bytes only |
| float | `vortex.alp` when the chunk's exceptions are few, else primitive | rugo decodes ALP 2.4x faster than the reference; the Parquet writer already has an ALP encoder (`_parquet_writer.hpp`, encoding 10) to reuse | **§6 did not rule ALP on write**: decision, with the bytes and read measurement |
| string, Draken dict shape | `vortex.dict` with values sorted and per-array `is_sorted`/`is_strict_sorted` true on the values array, codes bit-packed | whole-chunk dict or none, never a mid-chunk spill [L]; sorted values give code-range predicates and `DRAKEN_DICT_KEYS_SORTED` [L] | **needs consumer first**: dicts do not reach Draken as dict shapes yet (§9.5), so today a dict string costs a gather (1.58x slower than the reference) |
| string, dense | dict by Parquet's byte gate (dict ≤ 1.05×plain − code bytes); else `vortex.varbinview` (fast posture) or `vortex.fsst` (storage posture) | varbinview copies slots one-to-one (§2.8); FSST is the floor's string compressor (onpair is core2026.08 and excluded by D2) | FSST encode is new work; §6 did not rule it |

When strings should stay dictionaries:
- **Now:** only when the bytes gate says so. The read gain is IO only, because Draken receives
  materialised slots.
- **Once the dict shape reaches Draken:** at the same gate, and as one dictionary per file (the
  `vortex.dict` *layout*, values decoded once per column per file, as §5.2 plans), not per
  chunk.
  - [P] The reference writes exactly that: one 50-value values segment and one codes segment
    covering all 300 000 rows.
  - We would chunk the codes on the W5 grid. The dict layout's codes child may be `chunked` [I],
    to confirm against `vortex-data`.
  - Measured on Parquet: dictionary files were 34% faster on string-heavy ClickBench [L].
- Posture: §6 writes nothing compressed beyond the encodings, and `hits_vortex` is 14 GiB
  against 9.3 GiB of zstd Parquet (§9.10).
  - skene's measurements set the rule [L]: locally, none and LZ4 tie and zstd costs; remotely
    at ~64 MB/s zstd wins until ~1.25 GB/s. So the codec states where the file is read.
  - Within the floor that means buffer-level LZ4 (since 0.36) or `vortex.zstd` (core2025.06.0)
    over string data for a storage posture. Neither is decoded by rugo today (§9.5 list) [C].
  - Proposed as a later item, measured on remote bytes and wall. Locally it is expected to be
    neutral.

#### 9.12.5 W8: per-array statistics on each chunk

- [S] `ArrayStats` in the array flatbuffer: min and max with precision, sum, is_sorted,
  is_strict_sorted, is_constant, null_count, nan_count, uncompressed size.
  - The reference computes `Stat::all()` per chunk before compression.
  - Whether those stats survive onto the serialised compressed root is per encoding and
    unverified.
- We write is_sorted, is_strict_sorted, min and max (Exact), and null_count on each chunk's root
  array. The writer already has min and max for FoR. The sortedness is the verified kind: the
  writer computes it from the rows. That is skene's cluster-spec rule ("a verified promise,
  never a trusted claim") [L], and it is stronger than Parquet's caller-asserted `sorted_by`,
  which rugo does not check [C].
- Consumer: **needs consumer first.** The decoder would map `is_sorted` on a 65 536-row chunk to
  `DRAKEN_ROW_SORTED` on the unit's vector, which Parquet gets from `sorting_columns` [L]. That
  is only possible because of W5: one chunk is one unit.
- These live inside each data segment, so they are decode-time facts, not plan-time ones; a
  remote plan cannot see them without fetching the chunk. Plan-time sortedness, if a consumer
  wants it, is `is_sorted` / `is_strict_sorted` in `field_stats` (W1): standard slots the
  reference never fills.
- No consumer is known for file-level sortedness today. `is_strict_sorted` would prove
  distinct = non-null rows for `GroupLimitKeyBound` (its `proven` count), which matters only for
  a unique sorted key; Q17 does not need it (witnesses suffice). Not proposed until a shape
  wants it.

#### 9.12.6 Q5: sorting and clustering at write time

- **What the Parquet side does** [C]:
  - The rugo writer never sorts. `sorted_by` is the caller's claim, written as
    `sorting_columns` and trusted only from a rugo `created_by`.
  - Sorting happens upstream. Sort-aware compaction (`compaction_planning.py`) merges
    pre-sorted runs on the table's primary key and sets `sink.sorted_by`.
  - The ClickBench load step sorts by the primary key before writing (2026-10-24 post).
  - The Iceberg entry does not sort, by the benchmark's rules (2026-11-22 post).
  - The rugo Parquet mirrors are not sorted (§1.4 of the Parquet doc).
- **Where it belongs for Vortex: the same place.** Sorting is a sink/catalog decision: compaction
  and the table's declared key. It is not the writer's: the writer streams, and a sort needs the
  whole input. The writer's part is to record order, verified (W8 per chunk, and optionally
  `field_stats` for the file), never to sort.
- **Why it matters more than any stat above.**
  - Zone and file min/max prune only clustered data. skene measured zone maps rejecting exactly
    what file stats rejected on unclustered TPC-H and ClickBench [L], and the IPv4 CIDR pushdown
    gave zero IO reduction on an interleaved layout (memory
    `ipv4_cidr_pushdown_value_is_pruning_only`).
  - Q36–Q42 prune 10–35x in §9.11 only because `hits` is clustered on CounterID.
  - No new writer code follows from this. The proposal is that the Vortex engine sink honours
    the same `sorted_by` the Parquet sink receives, and that the catalog compaction path is the
    same for both formats (D6).

#### 9.12.7 Not proposed

- `vortex.zoned`, `bounded_min`/`bounded_max`, `vortex.onpair`: core2026.08. D2 excludes them,
  and `vortex.stats` already carries 64-byte truncated string bounds (W3).
- IsConstant, IsSorted and IsStrictSorted bits in the zone table: every reader drops them [S].
  Whether a 0.54 reader even accepts the extra bool columns is unverified.
- Zone-level Sum without the coverage consumer (W3 table).
- `uncompressed_size_in_bytes` in our zone tables: no consumer. In `field_stats` the slot is
  filled only if a reader requires it; it does not.
- A Parquet-style column order inside a block (narrow first, or co-access): modelled for
  Parquet and lost, or bought 3.5% at best (§3.2 of the Parquet doc) [L].

#### 9.12.8 Q6: decisions for the architect (beyond the standard stat set)

**RULED 2026-12-11 (architect: "it's a stat and we like stats at readtime"):**
- W2: the integer `sum` goes into `field_stats`. The sum-dtype check in W2 is still made, but
  only to decide which value fits that slot, not whether to write it.
- A1: file NDV, yes.
- A2: exact sums as int128, in user metadata, trusted from rugo only. Every integer column
  carries one, including the ones the Vortex sum slot cannot hold.
- A3: key-column bloom filters, yes.
- A4: a declared, verified cluster key, yes.
- Each still needs its reader consumer, and is scored by the purpose metric named below.

**RULED 2026-12-11, encodings on write (this closes §6's "ALP, FSST: not ruled"):**
- **ALP for floats, behind a compression gate.**
  - The writer encodes each float chunk with ALP, choosing (e, f) as the Parquet writer's ALP
    encoder does (`_parquet_writer.hpp`, encoding 10, exceptions included in the cost).
  - It keeps the ALP form only if that is smaller than the raw `vortex.primitive` bytes.
    Otherwise the chunk is written raw.
  - This is the Parquet writer's rule for codecs ("raw fallback when a chunk does not shrink").
  - ALP-RD is not written: a chunk ALP does not shrink stays raw.
  - The gate is per chunk, so a column can mix ALP and raw chunks. Every reader handles that,
    because the encoding is per array [S].
- **FSST for strings on the remote/storage posture only.** Local files keep `vortex.varbinview`.
  - On dict-shaped columns FSST goes on the dictionary *values*. Plain string views stay the
    local form.

**FSST predicates without decompressing: confirmed, and a constraint on the writer.**
- [S] Vortex does this itself. `encodings/fsst/src/compute/compare.rs`, `compare_fsst_constant`:
  - for Eq and NotEq against a constant, it compresses the literal with the array's own
    compressor (rebuilt from the stored symbol table);
  - it then compares the per-row compressed code bytes;
  - the empty literal is answered from `uncompressed_lengths` alone;
  - other operators fall back.
  - IN is a set of such encoded literals. NotEq is the complement, with nulls kept null.
- [S] It also has a LIKE kernel over FSST codes (`compute/like.rs`, `dfa/prefix.rs`,
  `dfa/flat_contains.rs`). Not part of this ruling; noted for the LIKE work.
- Why it is sound: a deterministic encoder sends one string to one code sequence. So code
  bytes are equal exactly when the strings are equal, *provided the literal is encoded by the
  same encoder that encoded the rows*. That proviso is the whole risk. A literal encoded
  differently from the rows matches nothing, and the result is a silently wrong answer
  (rows dropped).

What the writer must do so the reader can rely on it:
1. **One FSST encode function in rugo**, used both by the writer for rows and by the scan for
   predicate literals. It must be deterministic: its output is a function of (symbol table,
   input) only. How the table was trained does not matter; how a string is encoded against it
   does.
2. **One symbol table per FSST array (per 65 536-row chunk, W5)**, stored in the array as
   Vortex specifies. A literal is encoded once per chunk per literal, which is negligible next
   to 65 536 rows.
3. **Codes kept as the array's per-row code strings**, with `uncompressed_lengths` beside them.
   A row then tests as a length check plus a `memcmp` against the encoded literal; no row is
   decoded. Nothing else (no zstd or LZ4 wrapper) goes over the codes buffer. Compressing it
   would force a decompress before the compare and defeat the purpose.
4. **Dict columns:** values are FSST, codes are bit-packed. Eq/NotEq/IN are resolved once per
   file against the values, compressed or not, into a set of dictionary codes. The per-row work
   is then code membership. This is the cheaper path, and the reason FSST goes on the values
   and not on a dense column that would have been a dict anyway.
5. **Foreign files** (written by `vortex-data`'s fsst-rs encoder): the compressed compare is
   sound only if our literal encoder reproduces fsst-rs's encoding for the same table, including
   its symbol lookup (hash on the leading bytes, then two-byte codes, then escape).
   - Until a conformance test proves byte-identical encoding (our encode of each stored string
     equals its stored codes, over `vortex-data` files with FSST columns), the compressed
     compare is armed **only for rugo-written files** (user metadata `writer`, §6).
   - Foreign FSST columns decode, then compare. This is a correctness gate, not a performance
     gate: a mismatch would drop rows.

Consumer: **not built.** The Vortex scan decodes every projected column and then runs the
relocated `ExprFilter` (§9.9). Compressed predicates need the pushed Eq/NotEq/IN on a string
column to run inside `decode_unit`, over the FSST codes or dict codes, before any string is
materialised. That is the Parquet pattern's worker-side `Pass1Pred` and dictionary decode-skip,
applied at the encoding.

Purpose metric:
- remote ClickBench string-equality queries on the storage posture (for example
  `SearchPhrase <> ''`, `URL = …`, `CounterID = 62 AND …` with string predicates). Score decode
  time per unit and wall time against the same file with predicates run after decode;
- check that bytes read do not change (the gain is CPU only).

Each of these stays inside D2's letter: no new layout or encoding id. Another Vortex reader
ignores the content. They do go beyond "write what the floor's stat set defines", so they are
the architect's.

- **A1. File NDV per column.** Vortex has no NDV stat.
  - It would go in postscript user metadata (§2.2: at most 16 entries, keys ≤ 64 bytes), so all
    columns would share one entry, e.g. `rugo.ndv`, as one blob: exact below 1024, else KMV-1024
    as Parquet's `rugo.ndv.<col>` is.
  - Consumer: the join and GROUP BY estimators (`Manifest.estimate_cardinality`).
  - The Parquet record is the case for it: file NDV 5–50x low cost TPC-DS Q72 3.5x [L]. So is
    the warning: skene footer NDV flipped equality selectivity on skewed JOB columns (memory
    `ndv_equality_selectivity_beats_flat_fallback_only_without_skew`).
  - Purpose metric: TPC-DS Q72 and JOB plans on a Vortex mirror against the Parquet mirror.
- **A2. int128 exact sums**, if W2's check finds that Vortex's integer sum dtype cannot carry the
  totals Parquet's `rugo.sum` carries. These would go in user metadata, trusted from rugo only.
- **A3. Key-column bloom filters**, as a user-metadata-indexed segment.
  - The Parquet remote bloom round took Q20 (point lookup on scattered UserID) from 4.47 to
    1.30 s remote [L].
  - Zone min/max cannot do this on an unclustered key [L].
  - This needs a reader-side round like Parquet's, and a ruling on which columns.
- **A4. A declared cluster key** (skene §5.3b form: key columns, direction, verified across the
  whole file) in user metadata.
  - Consumer: a merge reader or Top-N that may skip sorting.
  - Not needed while per-chunk and file `is_sorted` (W8, W1) answer single-column order.

#### 9.12.9 Order of work, each closed by its purpose metric

1. Writer with W1 + W3 (int/date/timestamp) + W4 + W5, plus the `vortex.stats` reader branch in
   `column_zone_bounds`. Score: Q06 and Q36–Q42 local, against the reference-written file.
2. The Vortex manifest reader of `field_stats` (in progress in another session) consumes W1, and
   Q06 and Q17 are re-measured.
3. W6. Score: remote GETs and wall on `throttle_server`.
4. W2, after its dtype check. Score: Q02, Q03, Q29.
5. In each item's own order, only after its consumer: dict shapes into Draken (then dict layout
   with sorted values), float zone bounds, string zone bounds, per-unit coverage, Vortex
   `row_group_key_bounds`, W8 → `DRAKEN_ROW_SORTED`. ALP, FSST and the storage posture wait for
   the ruling §6 left open.

#### 9.12.10 Build log: the writer (2026-12-11)

Built: §9.12.9 item 1, plus W2, W6 and W8 (they cost nothing extra once the writer exists).
- `rugo/src/vortex/_vortex_writer.hpp`: pure C++ over logical-order buffers.
  - A front-to-back FlatBuffers writer and a ScalarValue protobuf encoder (the reader-side
    `flatbuf.hpp` / `proto.hpp` only read).
  - A FastLanes packer: the inverse of `fastlanes::unpack_block`.
- `rugo/src/vortex/vortex_writer.pxi`: the Draken edge, as `parquet_writer.pxi` is.
- `rugo.vortex.write_vortex(morsel) -> bytes`.
- Types:
  - written: INT8–64, UINT8–64, FLOAT32/64, BOOL, VARCHAR (Utf8), VARBINARY (Binary), DATE32
    (`vortex.date`, days) and TIMESTAMP64 (`vortex.timestamp`, the int64 in its own unit);
  - every column nullable;
  - refused by name: anything else, and an IPV4 UINT32 (it would read back as an integer);
  - timestamps carry no zone, as the Parquet writer's `isAdjustedToUTC = false` (Draken's UTC
    offset has no Python accessor).
- Layout: as W3, W4, W5 and W6.
  - struct → `vortex.stats` per column → `chunked` (one `flat` per 65 536 rows; a bare `flat`
    when there is one chunk) plus the zone-table `flat`;
  - data column-major in blocks of 4 chunks, then every zone table, then the tail;
  - an empty morsel gives a `chunked` with no chunks, as the reference writes it.
- Zone tables (W3, per its table): Min, Max and NullCount for ints, dates and timestamps; plus
  NaNCount for floats; Min and Max (64 B, truncated flag) and NullCount for strings; NullCount
  only for bool. No zone Sum. A stat null in every zone is left out, bit and field.
- field_stats (W1, W2): min and max (Exact; a string bound Inexact only when cut to 64 B, and an
  upper bound then), null count, NaN count for floats, the integer sum (i64 or u64; left out on
  overflow and for temporal columns), and `is_sorted` / `is_strict_sorted` verified over the
  rows when the column has no nulls.
- Per-chunk `ArrayStats` (W8): min, max, null count, and the verified sortedness of a chunk
  without nulls.
- Encodings:
  - integers, dates and timestamps: `constant`, else FoR over `bitpacked` (`bitpacked` alone
    when the minimum is 0), else `primitive` when the range needs every bit;
  - floats: `constant` or `primitive`;
  - bool: `constant` or `bool`;
  - strings: `constant` or `varbinview`;
  - a validity child only when a chunk has a null.
  - strings and integers: `vortex.dict` when it is smaller (see the dict entry below);
  - shortcut: chunks encode serially.
- Reader: `column_zone_bounds` and `zone_segments` (`decode.cpp`) now read `vortex.stats` zone
  tables. This was the "read it with the writer (P4)" shortcut in §9.11. It covers our files
  and the reference's `core2025.10.0` files.
- Checked (`tests/rugo/test_vortex_writer.py`):
  - a 300 000-row, 19-column table (nulls, NaN, constants, an all-null column, 64-byte-crossing
    UTF-8) reads back row for row in `vortex-data` 0.97.0 and in rugo;
  - filtered scans in `vortex-data` (which prune with our zone tables) match a Python filter;
  - every bit-packed width (1–63 for i64, 1–31 for i32) round-trips;
  - the layout, segment order, field_stats and string bounds are as above;
  - rugo reads zone bounds from our files and from the reference's `vortex.stats`;
  - re-writing a file rugo read back gives identical bytes: the writer is deterministic.
- Purpose metric (2026-12-11, Mac, AC power, idle, spill off). The same 8 ClickBench files
  were written three ways and queried by opteryx:
  - `rugo`: rugo's writer;
  - `ref1025`: `vortex-data` 0.97.0 at `core2025.10.0` (`vortex.stats` zones);
  - `zoned`: the §9.11 `vortex.zoned` files.

  Each query ran 5 interleaved rounds, with the arm order alternating each round. Times are
  medians in ms (script: scratchpad `vxtools/purpose.py`).

  | Q  | rugo | ref1025 | zoned |
  |----|------|---------|-------|
  | 06 | 1.3  | 1.1     | 1.4   |
  | 36 | 9.7  | 11.3    | 10.8  |
  | 37 | 8.7  | 8.9     | 9.0   |
  | 38 | 8.2  | 9.3     | 9.6   |
  | 39 | 21.1 | 22.7    | 23.5  |
  | 40 | 7.6  | 6.9     | 7.0   |
  | 41 | 5.7  | 5.9     | 5.8   |
  | 42 | 6.2  | 5.4     | 5.8   |

  - Query time is at parity. rugo is faster on Q36, Q38 and Q39 and slower on Q06, Q40 and Q42.
    Every difference is within about 1.6 ms.
  - Answers: Q38–Q41 pick different rows inside `LIMIT/OFFSET` on every arm, `zoned` too,
    because every row in the slice ties on `PageViews`. With `ORDER BY` and `LIMIT` removed,
    the full grouped results are identical on all three arms (13 299, 426 328, 41 194 and
    10 948 rows).
  - Size: rugo's files are 66 GB against 14 GB for `ref1025` (4.7×), because there is no dict,
    FSST or ALP. Writing took 5–35 s a file. These queries prune to a few zones, so the size
    barely shows in them. It will show in full scans and on remote storage. Size, not query
    time, is the gap that remains.
- Dict (2026-12-11, ruled the same day; it had been left out as a shortcut). The writer now
  makes one `vortex.dict` per chunk, for strings and integers (dates and timestamps included):
  - values sorted, with strict sortedness claimed on the values array;
  - codes u8 or u16, bit-packed; the codes carry the nulls;
  - `all_values_referenced` is true.

  Every non-constant string or integer chunk is encoded both ways and the smaller is kept.
  There is no 1.05 tolerance as in Parquet, because a dict string still reaches Draken as a
  gather (§9.12), so a dict that saves no bytes only costs reads. Tested in
  `test_dict_is_written_when_smaller` (both readers, the gate both ways, values strictly
  sorted).

  Re-measured the same way (5 rounds, interleaved; only the rugo arm was rewritten):

  | Q  | rugo + dict | ref1025 | zoned |
  |----|-------------|---------|-------|
  | 06 | 1.2         | 0.9     | 1.2   |
  | 36 | 13.8        | 10.6    | 10.5  |
  | 37 | 7.9         | 8.8     | 8.4   |
  | 38 | 11.3        | 9.2     | 8.7   |
  | 39 | 27.4        | 22.0    | 22.2  |
  | 40 | 7.2         | 6.9     | 6.6   |
  | 41 | 5.6         | 5.3     | 5.4   |
  | 42 | 5.4         | 5.0     | 5.1   |

  - Size: 66 GB → 23 GB, against 14 GB for `ref1025` (1.6×). Writing takes 24–31 s per file.
  - Q36, Q38 and Q39, which group on URL, Title or Referer, are 23–30% slower than `ref1025`.
    This is the gather cost §9.12 predicted. It goes away when dict shapes reach Draken
    (§9.12.9 item 5). The other queries are within 0.6 ms.
  - Answers: the full grouped results of Q38–Q41 are still identical on all three arms.
  - Where the gap is (`hits_007`, 831 MiB against 503 MiB, 328 MiB apart; by segment bytes per
    column):
    - OriginalURL, URL, Referer and Title make up 245 MiB (75%). They are long strings, which is
      where FSST applies (D13: remote posture only).
    - SearchPhrase: 14 MiB.
    - ClientEventTime, EventTime and LocalEventTime: 29 MiB. The reference uses an integer
      encoding rugo does not write yet; not examined.
    - Every other column is within 2.5 MiB, and rugo is smaller on 8 columns.
- ALP (2026-12-11, D13):
  - `vortex.alp` uses one (e, f) pair per chunk, from the Parquet writer's search. The values
    that do not read back bit for bit become patches (u16 row indices plus raw values). The ALP
    chunk is kept only when it is smaller than the plain chunk.
  - The search and the per-value test were moved out of `_parquet_writer.hpp` into
    `rugo/src/_alp_encode.hpp`, unchanged. Both writers use it; the Parquet tests still pass.
  - Tested in `test_alp_is_written_when_smaller`: both readers, bit for bit. One case has NaN,
    ±inf, 1e300, 1/3 and nulls as patches, and full-mantissa noise stays plain.
    - Draken turns -0.0 into +0.0 when it ingests a vector (`vector_from_sequence`), so the
      -0.0 patch path cannot be reached from Python.
  - ClickBench has no float columns, so ALP cannot move the purpose metric. The rewrite came out
    byte for byte the same size as the dict files.
  - Bytes, 300 000 f64 rows, against `vortex-data` at `core2025.10.0`:

    | data          | raw      | rugo     | reference |
    |---------------|----------|----------|-----------|
    | prices, 2 dp  | 2344 KiB | 627 KiB  | 626 KiB   |
    | sensor, 1 dp  | 2344 KiB | 261 KiB  | 259 KiB   |
    | `i / 8`       | 2344 KiB | 879 KiB  | 3 KiB     |

  - Fixed the same day (ruled), in both writers: the search sampled every 4th value of each
    1024-value vector.
    - On `i / 8` that sample held only whole and half numbers, so the search picked
      (e 16, f 15), which behaves like e 1. That pair failed on 75% of the full chunk, where
      (e 3, f 0) fails on none. The bytes test then kept the chunk plain.
    - The sampling stride now shares no factor with 10 (`alp_sample_stride`), because decimal
      structure comes in powers of 2 and 5: an odd stride of 5 would alias on `i / 5`.
    - `i / 8`, before → after: Parquet ALP 2637 → 660 KiB; Vortex 2347 → 879 KiB.
    - The decimal cases are unchanged.
    - Tested in `test_alp_sampling_does_not_alias_with_decimal_structure` (Parquet, divisors
      8, 5, 16 and 25) and in the `i / 8` and `i / 5` cases of `test_alp_is_written_when_smaller`.
    - The reference's 3 KiB on `i / 8` is not ALP: the data is an arithmetic sequence.
- Datetimeparts (2026-12-11, ruled):
  - Each timestamp chunk is also tried as `vortex.datetimeparts`: days, seconds within the day,
    and sub-seconds in the column's unit. It splits with truncating division, as the reference's
    `timestamp.rs` does, so pre-1970 values get negative parts.
  - Each part is the smallest of dict, FoR or constant. Days carry the validity.
  - The chunk is kept only when it is smaller than the `vortex.ext` FoR chunk.
  - Tested in `test_datetimeparts_is_written_when_smaller`, against both readers:
    - whole seconds;
    - pre-1970 values with sub-seconds and nulls;
    - values crossing the epoch;
    - random µs over 35 years, which stays FoR.
  - Size: 23.1 → 22.4 GiB in all; `hits_007` 832 → 806 MiB, closing 26 of the 29 MiB
    timestamp gap. `ref1025` is 13.6 GiB.
  - Re-measured the same way:

    | Q  | rugo | ref1025 | zoned |
    |----|------|---------|-------|
    | 06 | 1.3  | 0.9     | 1.3   |
    | 36 | 14.0 | 10.7    | 10.2  |
    | 37 | 8.1  | 8.4     | 8.8   |
    | 38 | 11.5 | 8.9     | 8.9   |
    | 39 | 27.9 | 22.3    | 22.2  |
    | 40 | 7.4  | 6.4     | 6.9   |
    | 41 | 5.5  | 5.5     | 5.1   |
    | 42 | 5.9  | 5.2     | 5.4   |

  - Times are the dict run's within noise; these queries filter on EventDate (a date), not on
    the timestamps. The full grouped results of Q38–Q41 are still identical on all three arms.
  - Gap now left: strings, which take FSST (remote posture, D13; designed in §9.12.11).
- **FSST, the writer marker and the posture (2026-12-11, §9.12.11 F1–F4).** Built: user metadata
  `writer`; `rugo/src/_fsst.hpp` (training, encoder, decoder; the reader's `decode_fsst` now
  decodes through it); `write_vortex(morsel, posture="local"|"remote")`.
  - The stored symbol order is the one fsst-rs validates: lengths 2 to 8 ascending, then the
    1-byte symbols. vortex-data refuses any other order.
  - F4 conformance, run in scratch: 54 `vortex.fsst` arrays written by vortex-data
    (`edition="core2025.10.0"`; URLs, hex, binary-ish bytes; up to 32 768 rows each). Our
    encoder, given each array's own table, reproduces its codes **byte for byte in all 54**.
    Not covered: FSST under dict values (the text column came out dict-rooted).
  - In the repository (architect's choice, a C++ driver over the Python test entry):
    `make fsst-test` (`rugo/src/fsst_test.cpp`, in `NATIVE_TESTS`) always checks round trips,
    the stored order and determinism. `tests/rugo/test_fsst_conformance.py` writes the
    vortex-data files, dumps every chunk-root `vortex.fsst` array and passes them as
    `FSST_ARRAYS=`. The driver must reproduce every array's codes and report the count; a
    flipped code byte fails it.
  - Sizes, 200 000 rows, `"local"` → `"remote"`: unique URLs 12.2 MB → 2.7 MB; URLs with nulls
    10.9 → 2.5 MB; 3 000 distinct URLs 974 → 454 KB (dict, FSST values); 40-hex-char strings
    10.9 → 4.6 MB; low-cardinality short words unchanged (values stay varbinview).
  - Write time about 2× local (45 → 80 ms for the unique URLs): training plus encode, twice
    for dict-shaped chunks (rows and values).
  - Tests: `test_fsst_is_written_when_smaller_on_the_remote_posture` (5 cases, both readers,
    deterministic bytes), `test_posture_is_local_or_remote`,
    `test_writer_identity_is_in_user_metadata`. `make q` passes.
  - F6, remote, run 2026-12-11 on hadro (`s3://`, SigV4; 50 ms a request, 100 Mbps a response,
    1 Gbps total), the native scan, medians of 3 interleaved rounds. The remote posture's
    ClickBench is 15 GiB (local posture 22.4, reference 13.6). All answers identical across the
    three arms (Q38–Q41 checked in full, ORDER BY/LIMIT stripped: they differ only in LIMIT ties).

    | Q | local ms / MiB | remote ms / MiB | reference ms / MiB |
    |---|---|---|---|
    | 36 | 2055 / 107.0 | 1439 / 56.2 | 1243 / 39.2 |
    | 37 | 1220 / 18.3 | 1073 / 10.9 | 1006 / 23.1 |
    | 38 | 2169 / 107.5 | 1555 / 56.6 | 1364 / 43.1 |
    | 39 | 2507 / 196.7 | 1755 / 107.3 | 1482 / 80.3 |
    | 40 | 1328 / 20.5 | 1313 / 20.5 | 1258 / 31.9 |
    | 41 | 1259 / 18.9 | 1253 / 18.9 | 1170 / 23.3 |
    | 42 | 1044 / 9.5 | 1052 / 9.5 | 910 / 7.5 |

    The posture does what it is for: half the bytes and 25–30% less wall on the string
    queries. The full 43-query run was stopped (the user, 2026-12-11: functional completeness
    first; performance is months of work). The harness is scratch (`remote_s3.py`, a counting
    hadro launcher).

- **Beta v1 round (2026-12-11; the bar: release and not die, slow is fine).**
  - Reader: vortex.timestamp in every unit (s/ms/us/ns) and any zone (UTC instants; the schema
    keeps the file's unit). Zone pruning scales a timestamp literal into the column's unit and
    does not prune by one it cannot state exactly (it assumed microseconds before).
  - Reader: decimals p <= 18 as DECIMAL, p <= 38 as DECIMAL128 (vortex.decimal,
    vortex.decimal_byte_parts without lower parts, and the generic constant/dict/sparse/masked
    over a decimal). The shared native column builder emits a direct int64 carrying the
    DECIMAL64 retag as DECIMAL (it routed it to the temporal builder). p > 38 refused by name.
  - Crash fixed: rugo's LocalFileTable kept a local file's mapping for the process's life, so a
    file rewritten in place between queries killed the process (SIGBUS) and one replaced by a
    rename read the old file. A cached handle is now checked (dev, inode, size, mtime) and
    replaced when the file changed. A file rewritten during a scan can still fault.
  - Writer: DECIMAL (p <= 18 as vortex.decimal_byte_parts over the int64 encodings, as
    vortex-data writes it; wider as vortex.decimal i128). Zones and field stats carry null
    counts only for decimals.
  - Fuzzed: 5,000 corrupted/truncated files through rugo.vortex and 400 through SQL, no crash.
  - Still refused by name: LZ4 buffers (no writer found that emits them), vortex.pco and
    vortex.zstd (vortex-data's opt-in compact mode), nested columns (D7), INTERVAL/NVARCHAR/
    VARIANT on write (D1).
  - make q, make slt and make ci pass.

#### 9.12.11 FSST on write: the open design (proposal, 2026-12-11)

D13 settled the codec: FSST only for the remote posture; FSST on dict values; one deterministic
rugo encoder shared by the writer and the scan; compares on codes only for rugo-written files.
This section covers the parts it left open. On `hits_007`, 245 of the 307 MiB still between
rugo and the reference sit in four long string columns (§9.12.10). The reference writes them as
dict, then FSST over the dict values (`vortex.dict` → `vortex.shared` → `vortex.fsst`).

**F1. How the writer is told the posture.** Proposed: `write_vortex(morsel, posture="local")`,
with `"local"` or `"remote"`.
- `"local"`, the default, is today's writer: dict or varbinview.
- `"remote"` also tries FSST, and keeps it only when smaller, as dict, ALP and datetimeparts do:
  - on the values of each string dict chunk;
  - on every string chunk that stays dense.
- Any other value raises.
- No engine sink writes Vortex yet (D6 is not built). When one does, it sets the posture from
  the destination: an object-store URL means `"remote"`. That rule is part of building the
  sink, not of this step.
- Rejected:
  - a string-encoding knob (`strings="fsst"`): it names the mechanism, not why it is chosen,
    and a later remote-only choice (for example zstd over string data, §9.12) would need a
    second knob;
  - inferring the posture inside rugo: rugo writes bytes and does not know where they go.

**F2. The writer marker is owed by §6 and is not written yet.** §6 specifies user metadata
`writer` = `rugo/<build id>`, but the writer built in §9.12.10 writes no postscript user
metadata. The compares on codes are armed by that key, so it is built first, using the Parquet
writer's build-identity string (`rugo/_build_identity.py`).

**F3. The encoder, our own (D4).**
- A shared header, `rugo/src/_fsst.hpp`, holds three functions:
  - `fsst_train(sample) -> table`: the FSST paper's five generations of symbol counting, at most
    255 symbols of 1–8 bytes;
  - `fsst_encode(table, string) -> codes`: escape code 255, as `decode_fsst` reads it;
  - the decode the reader already has.
- Deterministic: the training sample is a fixed stride over the chunk, with no random seed, so
  the writer stays byte-deterministic (§9.12.10 checks that a re-write gives identical bytes).
- `fsst_encode` is the one function D13 requires. The scan uses it to encode predicate literals
  against each chunk's stored table.

**F4. Conformance with fsst-rs, which decides whether foreign files can be armed.**
- The test: for each `vortex.fsst` array in files written by `vortex-data` (installed for the
  tests; no download), encode every stored string with `fsst_encode` and that array's own table.
  Our codes must equal the stored codes, byte for byte.
- Pass: compares on codes may be armed for foreign files too (an architect ruling).
- Fail: they stay rugo-only, as D13 says, and the failing strings are recorded.
- The test needs no fsst-rs source, only its output.

**F5. The scan side (consumer), not part of this step.**
- Comparing Eq, NotEq and IN on codes needs the pushed predicate to reach rugo's `decode_unit`,
  the Parquet `Pass1Pred` pattern.
- Today pass 1 evaluates the predicate on decoded Draken vectors
  (`native_vortex_latmat_scan_source.hpp`).
- It needs its own design: the engine → rugo predicate interface, and how a selection comes
  back. It follows the writer, scored on decode CPU per unit.

**F6. Purpose metric for the writer step.** Measured remotely over `dev/throttle_server.py`,
because the posture exists for remote reads:
- Arms: rugo `"remote"`, rugo `"local"`, `ref1025`.
- Measures: bytes, GETs and wall for Q06 and Q36–Q42, and for the full ClickBench set.
- Expected: bytes fall toward the reference's 13.6 GiB, and wall falls where IO dominates.
- The local arm shows the cost of the posture: FSST decode on every string read.

**Order:** F2 marker → F3 encoder with F4 conformance → F1 posture and gated FSST → F6
measurement → F5 consumer (its own design).

### 9.13 Vortex file statistics for the planner

The architect's lead: Q17 (`GROUP BY UserID, SearchPhrase LIMIT 10`) is served on Parquet by
`GroupLimitKeyBound`, which needs manifest statistics; Vortex gave the manifest none.

- `read_vortex_file_stats` (rugo_native): a file's row count and, for each integer, date and
  timestamp column, min, max and null count. Ruled (architect, after §9.12.1): read from the
  tail's statistics segment (`FileStatistics.field_stats`, one `ArrayStats` per field, parsed
  into `FileTail::field_stats`; bounds used only when recorded Exact). A column the tail does
  not cover (no segment, inexact bounds, no null count) is folded from its zone tables
  (`vortex.null_count` read alongside min and max). On the tiny ClickBench file all 77 columns
  come from the tail, exact, equal to the zone fold, and no zone table is read.
  `read_vortex_metadata` reports the parsed `field_stats`. `FileSystemConnector._native_manifest` writes them as the
  file's own statistics, as skene's footers are written: integer bounds in stored units (days,
  timestamp ticks, as Parquet's footers give them), and they win over ANALYZE's. Local files
  only, refused by name otherwise, as the scan is.
- `read_vortex_zone_key_bounds`: one column's per-zone (min, max), zones without a value left
  out. `row_group_key_bounds` serves Vortex zones as row groups (`supports_row_group_key_bounds`).
  No distinct count is proven (zone tables carry none).
- Effects, each checked against Parquet's answers: `COUNT(*)`, `COUNT(col)`, MIN/MAX of
  integer, date and timestamp columns (Q06) answered from statistics with no scan;
  `GroupLimitKeyBound` fires (Q17 shape on the tiny ClickBench file: every returned group's
  count exact).
- Not done: `LIMIT` with no aggregate is not pushed into the Vortex scan (Parquet pushes it and
  prunes files by record count); strings and floats have no statistics.

### 9.14 Two-pass top-N scan (late materialisation)

`SELECT <wide> FROM t WHERE <pred> ORDER BY <col> LIMIT n` (ClickBench Q23: 16.7 s against
Parquet's 34 ms in §9.11's run) decoded all 105 columns of every row and kept 10. Ruled
(architect, 2026-12-10): a separate Source, as skene and Parquet have, not a mode of the
Vortex Source as ORC has.

- `NativeVortexLatmatScanSource` (src/cpp/engine/native_vortex_latmat_scan_source.hpp).
  - Pass 1 decodes the predicate's columns plus the sort key, unit by unit, through a
    `VortexScan` whose units the zone bounds already cut, and evaluates the predicate through
    the pass-1 C ABI.
  - The cut keeps every survivor not strictly worse than the n-th best. It is the shared
    `topn_keep_mask`, the HeapSort's comparator, so ties, NULLs and NaN are right.
  - Pass 2 decodes the projection through a second `VortexScan`, over one row range per
    (file, 8192-row zone) holding kept rows, from the zone's first kept row to its last. It
    uses `VortexScan::decode_rows`, which `decode_unit` is now built on.
  - Threading is skene's: claim pass-1 units, a barrier, then claim pass-2 ranges.
- Compiler: `_vortex_latmat_scan_plan`, tried first in `_compile_vortex_scan`.
  - The shape is read off the plan above the scan by `_latmat_consumers`, renamed from
    `_skene_latmat_consumers` because it now serves both formats.
  - The predicate is the pushed conjuncts plus any residual Filter (which stays and re-runs).
  - It declines to the one-pass Source when the predicate is not c-native, the sort is not
    one plain projected column, fewer than 8 projected columns are left for pass 2, or the
    estimated selectivity is above 0.7 (skene's defaults).
  - Both passes build their scan with `_vortex_scan_plan_for`, which the one-pass path uses
    too.
- Checked:
  - On the test folder, the answers are Parquet's for unique keys, and for tied or NULL keys
    the keys are Parquet's and every row passes the predicate. Shapes outside the gates take
    the one-pass Source.
  - On the tiny ClickBench file (1M rows, 105 columns), four shapes give Parquet's answer and
    the one-pass Source's: 6–13 ms against 18 ms one-pass.
  - Full ClickBench (`FULL_SPLIT_VORTEX/af7416bf-20261210T230123.csv`, min of 5, against
    §9.11's run): Q23 16,707 → 534 ms (Parquet 34). In the same run the tail statistics
    (§9.13) took Q06 60 → 1 ms and Q17 399 → 28 ms. Suite sum 25.7 → 10.2 s (Parquet 3.8 s);
    geomean against Parquet 3.44x → 2.79x. Q16, Q20, Q21 and Q24, which no change touched,
    were 1.18–1.19x slower: unexplained, not re-run.
    - Worst left against Parquet: Q24 27x, Q02 27x, Q26 25x, Q03 16x, Q23 16x, Q21 9x.
- Q24's shape (`SearchPhrase <> '' ORDER BY EventTime LIMIT 10`) is a narrow projection, so
  pass 2 saves nothing; §9.15 covers it.

### 9.15 Top-N runtime boundary over zone bounds (Q24, Q26)

Parquet's runtime boundary (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md), with Vortex zone bounds
as the statistics. Ruled (architect, 2026-12-10: "Yes, Q24 and Q26").

- **Producer:** unchanged. The `TopNSink` publishes its running n-th best leading key.
- **Consumer:** `NativeVortexScanSource`. Before decoding a claimed unit it applies
  `topn_excludes_unit`, Parquet's row-group test over the unit's bounds:
  - skip when every non-null key is strictly worse than the boundary (ascending:
    min > boundary; descending: max < boundary);
  - and the NULLs cannot beat it: NULLS LAST, or a zone null count proving there are none;
  - a unit of NULLs alone is skipped under NULLS LAST only;
  - anything unknown keeps the unit.
- **Unit bounds:** `VortexScan::unit_key_bounds` folds them from the zones each unit
  overlaps, read when the boundary is armed.
- **Ordinal space:** stored integers are draken's ordinals for every type the compiler arms
  (`_topn_boundary_type_ok`: integers other than u64, DATE32, TIMESTAMP64).
- **Optimizer:** `TopNScanPushdownStrategy` now stamps the leading key (`topn_boundary_key`)
  for every connector, before the `supports_topn_pushdown` gate, because Vortex takes no
  pushed sort. Only the compiler reads the stamp.
- **Compiler:** `_arm_topn_boundary` arms it on the one-pass Vortex scan through
  `vortex_scan_pipelines`. Skip counts reach `row_groups_pruned_topn` through the shared
  fold.
- Checked:
  - On three clustered 200,000-row files with two workers, 8 or more of the 12 units are
    skipped for Q24- and Q26-shaped queries and for NULLS LAST. A unit holding a NULL is
    kept under NULLS FIRST.
  - Answers are Parquet's (keys only where NULLs tie). A float key arms nothing. The existing
    Parquet boundary and top-N pushdown tests still pass.
  - On the tiny ClickBench file (16 units, about as many workers), almost every unit is
    claimed before the first boundary: 0–5 skipped, both arms ~1.8 ms.
  - Full ClickBench (`FULL_SPLIT_VORTEX/af7416bf-20261210T233623.csv`, min of 5, against
    §9.14's run): Q24 212 → 28 ms and Q26 217 → 29 ms (Parquet 8 and 9). The other queries'
    median ratio was 1.03, with a Spotify helper using ~1.2 cores during the run. Suite sum
    10.2 → 9.9 s (Parquet 3.8 s); geomean against Parquet 2.79x → 2.58x.
    - Worst left against Parquet: Q02 29x, Q03 17x, Q23 15x, Q21 9.5x, Q20 9.4x, Q22 8.3x.
  - Rerun with the machine quiet (`af7416bf-20261210T234005.csv`): Q24 28 ms and Q26 28 ms
    again. Every query was 0.84–0.99x the loaded run's time (median 0.93): suite sum 8.9 s,
    geomean against Parquet 2.38x. Q16, Q20 and Q21's 1.18x in §9.14's run was load: here
    they are 324, 404 and 570 ms, below §9.11's numbers.
- The boundary in the two-pass Source's pass 1 (Q23) is §9.16.

### 9.16 Top-N boundary in the two-pass scan's pass 1 (Q23)

Ruled (architect, 2026-12-10: "Leave them, do Q23", after §9.15 showed the reference files
carry no sum at any level, so Q02 and Q03 are left to a scan).

- **Producer and consumer:** `NativeVortexLatmatScanSource` pass 1 is both, as Parquet's
  latmat pass 1 is (§4.2 of docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md).
- **Trackers:** pass 1 runs on every worker, so each worker keeps its own
  `TopNBoundaryTracker` over its units' survivor keys and offers its n-th best to the shared
  boundary. One worker's n-th best over its own survivors is already a sound boundary, and
  the shared value only tightens.
- **Skipping:** before decoding a unit, a worker applies `topn_excludes_unit` to the unit's
  sort-key bounds (`VortexScan::unit_key_bounds` on the pass-1 scan). A skipped unit
  completes with no survivors, so the barrier and the cut are unchanged.
- **Arming:** the compiler arms it through `vortex_latmat_scan_pipelines` in
  `_arm_topn_boundary`, with the same type gate. `arm_vortex_latmat_topn_boundary` refuses a
  direction that disagrees with the scan's sort, or a LIMIT outside the tracker's range.
- Checked on the clustered test files (wide, two workers): 8 or more of the 12 pass-1 units
  are skipped for an ascending `ts` sort and for NULLS LAST. Answers are Parquet's (keys only
  where NULLs tie under NULLS FIRST). Descending over ascending data skips nothing.
- Full ClickBench (`FULL_SPLIT_VORTEX/af7416bf-20261211T003119.csv`, min of 5, against
  §9.15's quiet rerun): **Q23 465 → 82 ms** (Parquet 34). The other queries' median ratio
  was 1.03 (0.95–1.53), with a video player and a browser using about 0.5 cores in all and
  slow first tries on several queries. Suite sum 8.89 → 9.01 s; geomean against Parquet
  2.38x → 2.39x.
  - Worst left against Parquet: Q02 27x, Q03 16x, Q21 8.7x, Q20 8.2x, Q22 7.9x, Q25 5.4x.

### 9.17 Remote reads (P3)

Asked (architect, 2026-12-11: "do remote reads first"), after §9.16 listed what the day-1 read
scope still lacks. **RULED 2026-12-11: "Yes, as proposed"**: R1–R8 below, built in that form. Remote reading is refused in three places today:
- **The scan:** `VortexScan` maps every file, and a remote path fails with "cannot open or
  map" (`scan.cpp`, a noted shortcut).
- **The manifest:** `_vortex_file_stats` raises NotSupportedError for a remote file.
- **Bind:** schema and zone key bounds go through `open_input_file(...).memoryview`, which
  for a remote file is the whole object.

What already fits:
- `FileTail` already parses a partial tail (`tail_len < file_size`).
- The decoder reaches file bytes only at a segment's offset (`File{data, size}` in
  `decode.cpp`).
- `vortex/scan.cpp` is compiled into `_operators.so`, which compiles `http_client.cpp`
  with `RUGO_ENABLE_HTTP=1`.
- `native_locations` already says how a native read authenticates: a GCS bearer header
  or S3 signed URLs.
- `_read_parquet_footer_envelope` is the bind-time tail-read pattern, using at most two
  `read_ranges`.

Proposed, each for a ruling:

- **R1. Bytes reach the decoder as a segment table, not a file pointer.**
  - `File` carries one pointer per segment of the file.
  - Local: every pointer is `map + offset`, computed once per file.
  - Remote: a unit's pointers are filled from its fetched buffers, and a segment the unit
    did not fetch is null. Decoding a null segment fails loudly, naming the segment.
  - One decode path, no dispatch on local versus remote.
- **R2. A segment walk.** `unit_segments(file, column, begin, end)` follows the same layout
  routing as `decode_layout` (struct → field, zoned → data child, chunked → overlapping
  chunks, dict → values and codes) and lists the segments a row range needs. A test holds it
  to `decode_layout`: every segment decode touches is listed, on the ClickBench files.
- **R3. The fetch (D8b).** Vortex gets its own short fetch step in rugo under
  `RUGO_ENABLE_HTTP`, as §5.1's table places the Vortex IO pipeline. It is not extracted
  from `ParquetIOPipeline`.
  - It uses the thread-local `HttpClient::get_many`, and gs:// / http(s):// URLs are formed
    as Parquet forms them.
  - Parquet's `coalesce_into` is a pure function over byte ranges; it is hoisted to a shared
    header, verbatim, and Parquet calls the hoisted copy. That is a small edit on the Parquet
    path, A/B'd as a no-op, rather than a second copy.
  - The standalone rugo wheel stays local-only, as its Parquet reader is.
- **R4. When it fetches: on the worker that claims the unit**, all projected columns'
  segments in one `get_many`, then decode. That's Parquet's coupled path. Fetch concurrency
  then equals the worker count; Parquet measured that a separate fetch-ahead pool matters
  remotely. Fetch-ahead is the next step, judged by remote ClickBench against Parquet, not
  built in the first landing.
- **R5. Opening files.**
  - File sizes come from the listing or the manifest.
  - At compile, one batched suffix GET per file (all files in one `get_many`), and a second
    GET only for a file whose tail is longer.
  - Then the zone tables of the columns that prune or bound the top-N, fetched the same
    way.
  - Two-pass scans use the same open.
- **R6. Bind.** Schema, manifest statistics (§9.13) and zone key bounds read through
  `filesystem.read_ranges`: the tail, plus the zone-table segments of the column asked for.
  The rugo bindings take (tail bytes, file size) and segment bytes in place of the whole
  file. The NotSupportedError in `_vortex_file_stats` goes.
- **R7. Auth and schemes:** `native_locations`, so gs:// and s3:// work as they do for
  Parquet, Avro and ORC; http(s):// works as Parquet's does.
- **R8. Caches (D9) wait.** Tail cache and C7 segment cache come after this lands, each
  justified by remote numbers (GETs and wall per query), not built now.
- **Tests:**
  - `tests/unit/connectors/_recording_object_store.py` serves the clustered and
    ClickBench-tiny folders over HTTP.
  - Answers must equal the local read, and the GET count is asserted: one tail batch, then
    one `get_many` per unit.
  - A live gs:// test is marked `live`.
- **Purpose metric:** remote ClickBench Vortex against Parquet over `throttle_server`, wall
  and GETs per query.

**Built 2026-12-11**, in the form above:
- **R1:** `SegmentTable` (`decode.hpp`) replaces the whole-file pointer in `decode_column` and
  `column_zone_bounds`. The local table is `whole_file_segments`, built once per file. A null
  entry fails as "segment N was not read".
- **R2:** `column_segments` / `zone_segments` walk the layout as `decode_layout` does.
- **R3:** `rugo/src/_range_coalesce.hpp` holds `coalesce_ranges`, moved verbatim from
  `ParquetIOPipeline::coalesce_into`, which now calls it; `RemotePlan::Extent` / `Group` alias
  its types. `rugo/src/vortex/fetch.hpp` (`RUGO_ENABLE_HTTP`) coalesces per object and issues
  one `get_many` on a thread-local `HttpClient`.
  - It refuses a response that is not exactly the bytes asked for, so a server that ignores
    Range fails loudly.
  - Its errors name the scan's path, never the URL, which may carry a signature.
  - Coalescing uses Parquet's `PARQUET_IO_COALESCE_*` bounds.
  - **Not A/B'd with a timer:** the move is textual, with the same code inlined at the same
    call. No remote Parquet run was taken before and after.
- **R4:** `decode_rows` fetches a remote unit's segments for every projected column in one
  batch, then decodes.
- **R5:** `VortexScan(paths, ScanSources{urls, sizes, access}, ...)` reads every remote tail
  in one batch (`tail_read_start` decides whether a second read is needed). Zone tables are
  fetched for the prune-term columns at open, and for the top-N key when the boundary is
  armed.
  - The arming calls and the plan build release the GIL, since they read over the network.
  - The two-pass scan's two plans each open the files, so its tails are read twice.
  - A remote file of unknown size (0) is refused.
- **R6:** schema, manifest statistics and zone key bounds read through `read_tail` /
  `read_segments` (`opteryx/connectors/vortex_io`), local and remote alike. The bindings take
  (tail, `file_size`, `segments`).
- **R7:** `VortexReadNode.native_scan_locations` via `native_locations`. The node carries
  `vortex_file_sizes` from the manifest. The remote refusals in the node and in
  `_vortex_file_stats` are gone.
  - `native_locations`' refusal text now says "Native data files" rather than "Avro and ORC".
  - http(s):// folders were not reachable at first: `native_locations` took gs:// and s3://
    only. Fixed 2026-12-12 (§9.19).
- **Tests:** `tests/unit/connectors/test_vortex_remote.py`. The recording store gained
  single-range GETs (`a-b`, `a-`, `-n`).
  - Seven query shapes equal the local read, using the same Source.
  - The two-pass scan with its boundary runs remotely.
  - Every object read is a Range GET carrying the header.
  - A pruned scan fetches under half the bytes.
  - With planning cached, a scan makes exactly one read per file tail plus one GET per unit
    (3 + 12).
- **s3:// against hadro** (`tests/integration/test_vortex_s3_hadro.py`): the same seven
  shapes through the platform `OpteryxS3FileSystem`, as SigV4-signed ranged reads at bind and
  presigned URLs in the scan. A signature-checking hadro serves locally written files, and the
  answers equal the local read. The recording-store test above covers the GCS bearer-header
  path, which hadro (S3 only) cannot.
- **Not done:** remote ClickBench over `throttle_server` (the purpose metric), fetch-ahead,
  and caches (R8).
- **Merge-gap sweep, 2026-12-13** (answers a public comment on the Vortex blog post: does
  "one request per block" hold, or does the link reward coalescing?).
  - Rig: 8 remote-posture ClickBench files (15 GB) behind hadro on loopback, shaped two ways
    (S3: 50 ms, 100 Mbps per response, 1 Gbps total; GCS-shaped: 30 ms, 220 MB/s per stream,
    270 MB/s total, from the 2026-10-30 probe). Both links are SIMULATED; no real S3/GCS.
    `waste_ratio` 0 so the gap alone merges; one GET capped at 8 MiB; "no merge" = cap 1.
    Medians of 3 rounds after a warm round, arm order rotated. GETs and bytes counted by an
    ASGI wrapper on the server. Harness was scratch (`sweep.py`), not kept.
  - Single-column scans (group-by, LIKE): 1543 GETs at every gap. Each ~1.8 MiB block is
    already one GET, so there is nothing to merge; "one request per block" holds there.
  - Multi-column reads with gaps (4 and 8 columns, `CounterID = 62` filter):

    | query | gap | GETs | requested MB | S3 s | GCS s |
    |---|---|---|---|---|---|
    | 4 col | no merge / 0 | 127 | 73.04 | 1.164 / 1.177 | 0.520 / 0.518 |
    | 4 col | 16 KiB | 73 | 73.07 | 1.132 | 0.497 |
    | 4 col | 64 KiB | 72 | 73.09 | 1.130 | 0.496 |
    | 4 col | 256 KiB | 66 | 74.00 | 1.121 | 0.496 |
    | 8 col | no merge / 0 | 223 | 126.61 | 1.630 / 1.605 | 0.735 / 0.736 |
    | 8 col | 16 KiB | 126 | 126.63 | 1.567 | 0.705 |
    | 8 col | 64 KiB | 123 | 126.69 | 1.593 | 0.712 |
    | 8 col | 256 KiB | 92 | 132.65 | 1.625 | 0.722 |

  - Payload bytes = the no-merge row. Waste at 256 KiB: 1.3% (4 col), 4.8% (8 col); at
    16 KiB under 0.02%. Most GET reduction (about 40%) is in the first 16 KiB of gap.
  - Time: the best gap is 3-4% under gap 0, about the noise floor; on these shaped links
    the GET count is not the cost. 256 KiB on 8 col is no faster than no merge (S3) and ~2%
    faster (GCS). Only an unshaped loopback run showed a clear gain (0.15 s to 0.08 s).
  - The shipped default (`PARQUET_IO_COALESCE_GAP_BYTES` 512 KiB, which Vortex reuses) was
    NOT compared against these; 16-64 KiB gets nearly all the GET saving at ~0 waste. Not
    changed: the default is the architect's call.
  - Not covered: 3 queries only (the 2.8 GB LIKE scan and a `SELECT *` point lookup were too
    slow under shaping); no priced per-GET / per-GB cost model; no real object store.

### 9.18 Nested reads: D7 built (2026-12-12)

**Lists → ARRAY.**
- `vortex.list`, `vortex.listview` and `vortex.fixed_size_list` are decoded, along with
  constant, sparse and masked lists, to any depth.
- They decode into a list level per depth: offsets, element validity, and the elements.
- They reach the engine as a new direct kind, `DK_ARRAY = 30`.
  - The `ColumnOut` carries the decoded `AvroColumn` in a new `nested` member.
  - The engine builds it with Avro's array builder, which moved to the shared
    `src/cpp/engine/native_array_column.hpp`.
  - Parquet's arrays are unchanged: they still go through `DK_POOL`.
- Refused by name: lists of dates, timestamps and decimals. The ARRAY child types do not carry
  them yet.

**Structs → NVARCHAR JSON text.**
- This applies to a struct column, or a list holding structs at any depth.
- The type is NVARCHAR, not VARIANT: Parquet's, Avro's and ORC's struct folds all produce
  NVARCHAR. VARIANT is Parquet's separate VARIANT logical type.
- **Rules:** fields in file order, a NULL field `null`, a NULL row SQL NULL, NaN and the
  infinities `null`, decimals bare, dates and timestamps quoted ISO 8601, binary quoted base64.
  - The value renderers are draken's shared `interop/value_format.hpp`, as Parquet's are.
  - A row's text is byte-identical to READ_PARQUET of the same row (tested).
- **Mechanism:**
  - Each field is decoded for the row range by the existing decoders.
  - A list of plain values inside a struct is decoded as a list level and rendered from it.
  - One pass over the rows then writes the text.
  - Every encoding over a struct column that is not struct-specific (constant, dict, sparse,
    masked, run-end) works on the text unchanged.
- **Found on disk** (vortex-data 0.97.0):
  - The `vortex.struct` layout's children are [validity when nullable, fields…].
  - The `vortex.struct` array's children are [validity when present, fields…], so validity
    comes first in both.
  - A constant struct is a `ListValue` scalar of its field values.
- A struct field of a type not read is refused, naming the field, e.g. `struct field 'm': a map
  column is not implemented yet`.
- **Not done:**
  - No pruning or predicate inside a folded struct.
  - No statistics.
  - Every field is decoded even when SQL reads one.
  - The text is built per row in a `std::string` (a `shortcut:` comment).
  - Map, Union and Variant stay refused.

**Checks:**
- `tests/unit/connectors/test_read_vortex_lists.py` (19 tests) and
  `test_read_vortex_structs.py` (10 tests): every element and leaf type, nesting, NULL and
  constant columns, and SQL.
- Subprocess-per-file fuzzes against vortex-data:
  - lists: 1 000 files, 0 bad;
  - structs: 480 files, 0 bad.
  - The first struct batch found the validity-first ordering above.

### 9.19 Unreadable columns and http(s):// folders (2026-12-12)

- **An unreadable column fails only a query that reads it.**
  - Before: bind refused the whole file when any column was one the decoder does not read,
    selected or not.
  - Now `vortex_io.header_schema` binds such a column untyped (ColumnType None), for
    READ_VORTEX and folder datasets alike.
  - Every query that reads it (projection, `*`, a predicate, a sort key, an aggregate) puts
    it in the scan's read set. There `_vortex_scan_plan_for` refuses with rugo's reason,
    e.g. `Cannot read column 'h' of the Vortex file …: an f16 column has no Draken type.`
  - The reason comes from `VortexScan::column_refusal`, on a plan over the first file and
    that column alone: no bind-time plumbing, no second copy of the rule.
  - The folder manifest leaves the column out (no statistics; `Manifest.position_of` finds
    columns by name), so COUNT(h) or MIN(h) is never answered from metadata.
- **http(s):// data files** are fetched as they are, with no credential, as Parquet's and
  READ_*'s are.
  - Built in `native_locations`, which Avro and ORC share, so their folders take
    http(s):// too.
  - A dataset mixing http(s):// files with gs:// or s3:// objects is refused, since one
    header serves the whole scan.
- **Checks:**
  - `test_vortex_folder_dataset.py`: an unreadable column, through a folder and through
    READ_VORTEX, fails only the five reading shapes.
  - `test_vortex_remote.py`: an http:// folder answers all seven query shapes as the local
    read does, with Range reads and no Authorization header.
  - `test_native_locations.py`: URLs pass through as they are; mixing URLs with store
    objects is refused.

## 10. If D0 = (b) FFI instead

The vortex workspace would be vendored at a pinned tag, built by setuptools-rust/cargo as a
static library (`vortex-ffi` exposes `staticlib`), and linked into an opteryx_core extension
in `src/`. That needs Rust 1.95 (`rust-version`). A C++ source would wrap
`vx_data_source` → `vx_scan` (projection and filter as `vx_expression`, row range, limit) →
`vx_partition_next` per worker, with arrays imported through the Arrow C Data Interface into
draken. That import is a new Arrow-C importer: arrow-rs is not PyArrow, but it is
still the Arrow memory model at our boundary. Vortex's runtime threads would be capped to
1 and driven from our workers. Our predicates would have to be translated into Vortex
expressions, carrying the float and temporal semantic gaps ClickHouse hit. Writing would go
through `Writer::open` / `push` / `finish`, giving the reference BtrBlocks compression for
free. Standalone rugo would get nothing. It is faster to the first correct read, with
everything after that outside our control.

## 11. Decisions requested

- **D0** route: native rugo implementation / FFI to the Rust crate. **RULED 2026-12-10:
  native, in rugo, following the Parquet pattern.**
- **D1** opteryx types with no Vortex dtype (NVARCHAR, INTERVAL, VARIANT): refuse on write
  or tag as an extension. **RULED 2026-12-10: tag as `opteryx.*` extensions** (§3).
- **D2** writer floor and encodings. **RULED 2026-12-10 (encodings): FoR + bit-packing for
  integers from the start**, chosen statically from chunk min/max (§6). **RULED 2026-12-10
  (floor): ≤ `core2025.10.0` with `vortex.stats`**, so any Vortex ≥ 0.54 reads our files.
- **D3** `vortex-data` as a pinned dev/test-only dependency for fixtures and read-back.
  **RULED 2026-12-10: yes** — `vortex-data==0.97.0` in `tests/requirements.txt`.
- **D4** vendor CWI's FastLanes/ALP/FSST C++ or write our own. **RULED 2026-12-10: our own
  minimal implementation, nothing vendored** (§4).
- **D5** share the hand-written FlatBuffers codec with the Nimble work if both proceed.
  Not a live decision: the Nimble proposal is unratified, so the codec is written in
  `rugo/src/vortex/` and moves only if Nimble is ever approved.
- **D6** engine sink + catalog write path, or rugo API + CLI only. **RULED 2026-12-10: the
  full path** (§5.3, P5). **Superseded for now, 2026-12-11:** the engine stays a Parquet engine.
  Vortex stands where Avro does: SQL reads it, the rugo API (`write_vortex`) writes it, and every
  data file SQL writes is Parquet. No engine sink, no catalog path.
- **D7** nested data. **RULED 2026-12-10: List / FixedSizeList / ListView → ARRAY, nested
  Struct → VARIANT** (as the Parquet reader folds STRUCT today), both on read. **Built
  2026-12-12 (§9.18)**; the folded type is NVARCHAR, which is what Parquet, Avro and ORC
  produce (the first open point below). Consequences, as written before the build:
  - The rendering rules are Parquet's, already ruled (member order = file order, NULL field
    = `null`, NaN/Inf = `null`, quoted ISO temporals, base64 binary). The *assembly* is not
    reusable: `nested_json.cpp` does Dremel record assembly over leaf chunks with
    repetition/definition levels, and Vortex has no levels — a struct is child arrays plus a
    validity. The Vortex fold is a new, simpler walk that must emit byte-identical JSON; the
    value renderers are shared.
  - The exact draken type the folded column carries is whatever the Parquet path produces
    for a struct today; that file's header calls it NVARCHAR while the reader folds VARIANT.
    Confirmed from the code before the fold is written, not assumed here.
  - Read-only. A struct read as VARIANT cannot be written back as a Vortex struct; what the
    writer does with a VARIANT column is D1.
  - Zone pruning and predicates do not reach inside a folded struct.
- **D8** what is shared with the Parquet pipeline. The output contract (`MorselRef`,
  `ColumnOut`, `DirectKind`, `Pass1Pred`, `KeyAdmission`) and the IO layer (`LocalFileTable`,
  `MappingReaper`, range coalescing) are defined inside `rugo/src/parquet/io_pipeline.hpp`.
  (i) Hoist them to a shared rugo header that both pipelines include — one definition, but an
  edit to the hot Parquet scan path, so it is benchmarked as a no-op before Vortex builds on
  it. (ii) Vortex includes the Parquet header as it is. (iii) Vortex gets its own copies.
  After the read in §5.1 this splits in two:
  - **D8a, local IO + output contract (lines 94–842). RULED 2026-12-10: (i), a shared rugo
    header.** A verbatim move that `io_pipeline.hpp` then includes — no code changes, still
    A/B'd as a no-op on the Parquet scan, landing before P2. Not started; it is the first
    code change of this work and waits for the word to begin building. Header name and
    location are not chosen (`rugo/src/` beside `_writer_pool.hpp` is where the other
    cross-format headers live). (ii) is cheaper today but compiles
    5 700 lines of Parquet into the Vortex pipeline and makes Vortex depend on Parquet's
    decoder headers.
  - **D8b, remote fetch.** Not hoistable by a move: it is woven into the class. Either a
    range-fetcher is extracted from `ParquetIOPipeline` (a real refactor of the remote hot
    path, with its own A/B), or Vortex gets its own. Not decidable until the class body is
    read; it is needed at P3, not P2, so it can wait for that read.
  - Rejected without asking: one pipeline class with a per-format decode hook. That is
    dynamic dispatch on the scan hot path (§2 of CLAUDE.md), and the class is row-group and
    page shaped throughout.
  - A naming consequence of sharing `MorselRef`: `rg_idx` would carry a Vortex row-range
    index. **RULED 2026-12-10: rename it** to a format-neutral name, across every user.
    Order: the verbatim move first, benchmarked alone; the rename second, as its own
    mechanical change. The new name is not chosen (`unit_idx` is the proposal: the index of
    the scan's unit of work, a row group for Parquet and a row range for Vortex). The same
    rename reaches `WorkItem::rg_idx` and the `.pxd` only if they are the same concept —
    checked when the rename is made, not assumed.
- **D9** what a C7 cache entry holds for Vortex. Parquet caches the decompressed chunk image
  because decompression is the cost. Default-written Vortex has no general-purpose
  compression to undo (§2.6), so the options are the raw segment bytes (saves the GET only),
  or no entry at all for local files. (Recommended: raw segments for remote, nothing for
  local; measured in P3.)
- **D10** the acceptance measure in §9, and the ClickHouse numbers it is judged against.
- **D11** (from §9.1) `vortex.onpair` in the v1 reader set. §1 refuses it; the 0.97 default
  writer emits it for high-cardinality strings, so refusing it refuses ordinary current
  files. **RULED 2026-12-10: read it in v1.** Its decoder is not yet read from the Vortex
  source, so §2.8 has no note for it and its cost is unknown; P0 reads it. Reader only — the
  writer does not emit it.
- **D12** writer statistics beyond the reference's (§9.12.8). **RULED 2026-12-11:**
  - the integer `sum` in `field_stats`;
  - int128 exact sums, file NDV, key-column blooms and a verified cluster key, all in user
    metadata and trusted from rugo only.
- **D13** encodings on write (§9.12.8). **RULED 2026-12-11:**
  - ALP for floats, kept only when it is smaller than raw;
  - FSST for strings on the remote posture only, with local files staying varbinview;
  - Eq/NotEq/IN must be able to run on FSST codes, with one shared deterministic rugo encoder.
    The compressed compare is armed only for rugo-written files until conformance with fsst-rs
    is proven.
