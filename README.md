# Opteryx Core

Opteryx Core is the SQL execution engine behind [opteryx.app](https://opteryx.app). It is a fork of [Opteryx](https://github.com/mabel-dev/opteryx) with a smaller, more opinionated API and configuration surface, shaped around the workloads used by the hosted service.

This library is designed for fast, read-heavy analytical queries over columnar data. It handles SQL parsing, planning, predicate pushdown, projection pruning, and execution so you can query datasets from Python without standing up a separate warehouse.

Query planning is Python; query execution is native. Once the planner has produced a physical plan, the engine runs it in compiled code end to end — scan, operators, scheduling, and dispatch — and the engine needs neither PyArrow nor NumPy.

This project is opinionated toward the needs of `opteryx.app`. It is still useful as a standalone library if you want to query local Parquet, JSONL, CSV, and `.skene` data, embed SQL into a Python service or notebook, or experiment with engine internals directly.

## Requirements

- Python 3.14 (enforced for local development and building; the package metadata allows 3.11+)
- A C/C++ toolchain for local source builds
- Rust/Cargo for the Rust extension in `src/`

## Hardware Support

Wheels are built against a fixed instruction-set floor. A CPU below the floor will fail with an illegal-instruction error rather than run slowly.

- **x86-64:** Haswell (2013) or later — AVX2, BMI1/2, FMA, PCLMUL.
- **ARM (AArch64):** ARMv8-A **with the AES/PMULL crypto extension**. Plain ARMv8-A is not enough.

| ARM hardware | Supported |
|---|---|
| Apple Silicon (M1 and later) | Yes |
| AWS Graviton 2 / 3 / 4 | Yes |
| Google Axion, GCP Tau T2A (Ampere Altra) | Yes |
| Ampere Altra / AmpereOne (Azure, Oracle A1, Hetzner) | Yes |
| Microsoft Cobalt 100 (incl. GitHub `ubuntu-24.04-arm` runners) | Yes |
| NVIDIA Grace | Yes |
| Raspberry Pi 5 (Cortex-A76) | Yes |
| Raspberry Pi 4 / 400 / CM4 (Cortex-A72, no crypto extension) | **No** |
| Raspberry Pi 3 / Zero 2 W (Cortex-A53, no crypto extension) | **No** |
| 32-bit ARM (ARMv7) | **No** |

On Linux you can check a machine with `grep -m1 -o -w aes /proc/cpuinfo` — no output means the CPU is below the floor.

### Building from source on a Raspberry Pi 5

Any Raspberry Pi 5 runs the published wheels. Building from source needs more:

- **8 GB RAM or more.** The largest translation unit peaks at 5.3 GB on its own, so 2 GB and 4 GB boards cannot build. On 8 GB, build with `make compile JOBS=2`; the default (one job per core, 4) runs out of memory.
- **GCC 14: Debian 13 (trixie) / Raspberry Pi OS trixie.** GCC 12 (bookworm) rejects `vmull_p64` under `-march=armv8-a+crc+aes`, because its `arm_neon.h` gates PMULL behind `+crypto`.
- **NVMe storage recommended.** The source tree, without the large benchmark datasets, is about 4.2 GB.
- **Toolchain:** Python 3.14, Rust (rustup), `build-essential`, `pkg-config`, `libssl-dev`, `libnghttp2-dev`, and `clang` (the native tests in `make q` call `clang++` directly).

A full `make compile JOBS=2` takes about an hour on a Pi 5 (8 GB, NVMe).

## Install

```bash
pip install opteryx-core
```

Import it as:

```python
import opteryx
```

## Quick Start: Query Local Files

If your current working directory contains local Parquet data, the simplest way to use Opteryx Core is to register a local workspace and query it with dot-separated names.

```python
import opteryx
from opteryx.connectors import DiskConnector

opteryx.register_workspace("data", DiskConnector)

session = opteryx.session()

for morsel in session.execute_to_morsels("SELECT id, name FROM data.planets WHERE id < 5"):
    print(morsel)
```

Results arrive as Draken morsels — batches of columns — streamed as the engine produces them, so a large result never has to fit in memory at once. A morsel prints as a table, and carries `num_rows`, `column_names` and `column(name).to_pylist()` for getting at the values. Once the stream has been read to the end, `session.rowcount` is the number of rows it delivered.

In this model, dataset names are resolved relative to the current working directory. For example, `data.planets` resolves to `./data/planets`, and Opteryx Core reads the files it finds there, detecting the format from their extension. See [File Formats](#file-formats) for what it can read.

There is also a command line, for querying without writing Python:

```bash
python -m opteryx "SELECT id, name FROM data.planets WHERE id < 5"
```

## What It Is For

- Powering the execution layer used by `opteryx.app`
- Running analytical SQL against local Parquet, CSV, JSONL, and `.skene` data
- Embedding a query engine inside Python applications, scripts, notebooks, and services
- Working on engine internals such as planning, native execution, and file-format performance
- Using the file engine on its own, via the `rugo` wheel

## Local Development

The supported local build path is the repository Makefile:

```bash
make dev-install
make compile
make q
```

Useful targets:

| Target | Purpose |
|--------|---------|
| `make compile` | Clean in-place build of Cython, C++, and Rust extensions |
| `make c` | Incremental extension build |
| `make q` | Fast SQL shape smoke test |
| `make test` | Full pytest suite after compiling |
| `make slt` | Full sqllogictest suite (required for sign-off) |
| `make ci` | CI's test set, run offline (required for sign-off; needs `opteryx-iceberg` cloned beside this repository) |
| `make dt` | Draken native unit tests |
| `make reference` | Regenerate reference catalogs (functions, operators, types, etc.) |
| `make check` | Ruff and import-order checks without modifying files |

Do not use `pip install .` as the primary development build path; `make compile` matches the layout expected by this repository.

## Repository Layout

| Path | Purpose |
|------|---------|
| `opteryx/` | SQL engine — parser bindings, binder, optimizer, physical planner, connectors, and the native execution engine |
| `draken/` | Native columnar vector substrate (`DrakenVector`) and morsels; zero external dependencies |
| `rugo/` | File engine — reads and writes Parquet, CSV, JSONL, and Avro, and reads ORC and Vortex. Also published standalone; the source is opteryx-free |
| `skene/` | The `.skene` columnar file format — C++ reader, writer, and normative specification. Ships inside `opteryx-core` only |
| `src/` | Opteryx compute extension sources: Rust (`opteryx_dialect.rs`) and C++ (`src/cpp/`) |
| `reference/` | Generated catalog snapshots (functions, operators, types, joins, clauses). Source of truth for code generation — regenerated by `make reference`, never hand-edited |
| `tests/` | Unit, integration, fuzzing, sqllogictest, and benchmark harnesses |
| `testdata/` | Local datasets and benchmark fixtures |
| `docs/` | Design documents and engineering notes (user documentation lives at [docs.opteryx.app](https://docs.opteryx.app/)) |
| `dev/` | Development, release, vendoring, and analysis scripts; never imported by production code |
| `scratch/` | Experimental prototypes and one-off investigations; not packaged |
| `third_party/` | Vendored native dependencies |
| `build_common.py` | Shared build machinery and the single-source extension definitions for draken, rugo, and skene |

## Distributions

This is a single repository that produces two wheels from one source tree. They are packagings of the same sources, not separate forks, so they cannot drift: the extension definitions are single-sourced in `build_common.py`.

| Wheel | Import as | Contains | For |
|-------|-----------|----------|-----|
| `opteryx-core` | `opteryx` | The full SQL engine, bundling draken, rugo, and skene | Querying data with SQL — the primary distribution |
| `rugo` | `rugo` | The file engine (Parquet, CSV, JSONL, Avro, ORC, Vortex) plus draken | Reading and writing files without the SQL engine |

`draken` is not published separately; it ships inside both. `skene` is not published separately either; it ships inside `opteryx-core` only, and the `rugo` wheel does not carry it. Opteryx never depends on the published `rugo` wheel; rugo is intrinsic to it, and the standalone wheel is a separate packaging of the same code.

Wheels are built in CI, never locally. For local development use `make compile`, as above.

## File Formats

Datasets are read by extension, and a dataset is one format throughout — a directory mixing formats is an error rather than a best-effort read.

- **Parquet** — the default for stored data and for interchange, read through rugo
- **JSONL** — read through rugo. Folder datasets need the `.jsonl` extension (optionally compressed, such as `.jsonl.gz`); name an `.ndjson` file directly with `read_jsonl()`
- **CSV** — read through rugo, by naming the file with `read_csv()`; a folder of CSV files cannot be queried as a dataset
- **Avro** — read through rugo's native Avro reader; supports both folder datasets and direct file access with `read_avro()`
- **ORC** — read through rugo's native ORC reader; supports both folder datasets and direct file access with `read_orc()`
- **Vortex** — read through rugo's native Vortex reader; supports both folder datasets and direct file access with `read_vortex()`
- **`.skene`** — the draken-native format. It stores one or more row groups of draken vectors losslessly, including the things Parquet drops: an IPv4 column round-trips as a `UINT32` refined by an `IPV4` logical descriptor rather than losing the refinement, and dictionary encoding and layout hints are restored rather than re-derived. It is deliberately not portable and no foreign reader is promised, so Parquet remains the right choice for interchange; `.skene` is for cases where the draken-native round trip is what matters. See [`skene/FORMAT.md`](skene/FORMAT.md) for the specification.

Parquet, CSV, JSONL, Avro, ORC, and Vortex files can also be named directly with the `read_parquet()`, `read_csv()`, `read_jsonl()`, `read_avro()`, `read_orc()`, and `read_vortex()` table functions. A `read_avro()` glob takes its schema from the first file, and every other file is read as that schema — a field a file lacks is NULL (or its default), an `int` widens to a `long`, and a file that cannot be read that way fails the query naming it. ORC reads its schema from the file's footer, and Vortex reads its schema from the file's tail. There is no `read_skene()` — skene datasets are read through a registered workspace like any other dataset.

## Best With Opteryx Catalog

Opteryx Core works best when paired with the `opteryx_catalog` library. That is the intended model for named datasets, catalog-backed tables, and the general experience used in `opteryx.app`.

Typical setup:

```python
import os

import opteryx

from opteryx import set_default_connector
from opteryx.connectors import OpteryxConnector
from opteryx_catalog import OpteryxCatalog

set_default_connector(
    OpteryxConnector,
    catalog=OpteryxCatalog,
    firestore_project=os.environ["GCP_PROJECT_ID"],
    firestore_database=os.environ["FIRESTORE_DATABASE"],
    gcs_bucket=os.environ["GCS_BUCKET"],
)
```

Once configured, you can query catalog-backed datasets using dot-separated names such as `public.space.planets` or `opteryx.ops.billing`.

For local data, Opteryx Core is typically used through registered workspaces such as `testdata`, `scratch`, or `data`. Queries refer to datasets by dot-separated names relative to the workspace root, for example `testdata.planets`, `testdata.satellites`, or `scratch.signals`.

## Where It Fits

Opteryx Core is best thought of as an embedded analytical engine rather than a full end-user platform. If you want a hosted experience, multi-tenant service features, and the broader product workflow, use [opteryx.app](https://opteryx.app). If you want the core engine in your own environment, this package gives you that engine directly. If you want the intended table-resolution model, pair it with `opteryx_catalog`.

## Contributing

If you use Opteryx-Core yourself, we want to hear from you.

- Use it on your own datasets
- Raise bugs when queries, schemas, or performance do not behave as expected
- Open pull requests for fixes, tests, docs, or performance improvements
- Share repro cases, failing queries, and edge-case Parquet files

This project is being actively built, and outside usage helps make it better.

## Third-party benchmark material

The Apache-2.0 licence covers Opteryx-Core's own code. It does not cover the
benchmark queries, data and results derived from ClickBench (CC BY-NC-SA 4.0),
TPC-H, the Join Order Benchmark and the H2O db-benchmark (MPL-2.0), which keep
the terms of their upstream sources. TPC-H results here are derived from TPC-H,
are not audited, and are not comparable to published TPC-H results. See
[THIRD_PARTY_BENCHMARKS.md](THIRD_PARTY_BENCHMARKS.md) for attributions, licences
and changes made.

Docs: https://docs.opteryx.app/
Source: https://github.com/mabel-dev/opteryx-core
License: Apache-2.0
