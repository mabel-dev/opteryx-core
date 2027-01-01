# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

import json
import typing
from os import environ
from typing import Optional

from opteryx.compiled.platform import cpu_count as _host_cpu_count  # HOST_CPU_COUNT-aware (draken/core/host_cpus.h)


def get(key: str, default: Optional[typing.Any] = None) -> Optional[typing.Any]:
    """
    Retrieve a configuration value.

    Parameters:
        key (str): The key to look up.
        default (Optional[Any]): The default value if the key is not found.

    Returns:
        Optional[Any]: The configuration value.
    """
    return environ.get(key, default=default)


_TRUTHY = frozenset({"1", "true", "yes", "on"})
_FALSY = frozenset({"0", "false", "no", "off"})


def get_bool(key: str, default: bool) -> bool:
    """
    Retrieve a boolean configuration value from the environment.

    `bool()` of any non-empty string is True, so `FLAG=false` and `FLAG=0` must not be
    parsed that way. An unset variable takes the default; anything else is parsed
    case-insensitively and an unrecognised value raises rather than being silently
    misread as its opposite.

    Parameters:
        key (str): The environment variable to look up.
        default (bool): The value used when the variable is unset.

    Returns:
        bool: The configuration value.
    """
    value = environ.get(key)
    if value is None:
        return default
    text = value.strip().lower()
    if text in _TRUTHY:
        return True
    if text in _FALSY:
        return False
    raise ValueError(
        f"Invalid boolean for `{key}`: {value!r}. Expected one of "
        f"{sorted(_TRUTHY)} or {sorted(_FALSY)}."
    )


def parse_json(value: typing.Any, default: typing.Any = None) -> typing.Any:
    """
    Parse a JSON value from text or return the object when already structured.
    """
    if value is None:
        return default
    if isinstance(value, (dict, list, tuple)):
        return value
    text = str(value).strip()
    if not text:
        return default
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return default


# fmt:off

# These are 'protected' properties which cannot be overridden by a single query

DISABLE_OPTIMIZER: bool = get_bool("DISABLE_OPTIMIZER", False)
"""**DANGEROUS** This will cause most queries to fail."""

OPTERYX_DEBUG: bool = get_bool("OPTERYX_DEBUG", False)
"""**DANGEROUS** Diagnostic and debug mode - generates a lot of log entries."""

ALLOW_LOCAL_READS: bool = get_bool("ALLOW_LOCAL_READS", True)
"""Let READ_* table functions reach this machine and its private network: a local
path (no scheme), and http(s) hosts that resolve to loopback, private, link-local
or other non-public addresses (checked natively at connect time, so redirects and
DNS tricks are covered too). A PostgreSQL workspace's host is held to the same
check. On by default for local use; a shared deployment MUST set
ALLOW_LOCAL_READS=0, because there those reads expose the server's own files,
environment and internal services."""

FIRESTORE_AMBIENT_PROJECTS: frozenset = frozenset(
    project.strip()
    for project in str(get("FIRESTORE_AMBIENT_PROJECTS", "")).split(",")
    if project.strip()
)
"""Comma-separated GCP projects a Firestore binding may read WITHOUT stored
credentials, using this process's own Google credentials. Empty by default: a
binding that names no credentials is refused, because the server's identity could
otherwise read any project that granted it access - another tenant's included."""

EMIT_BILLING_EVENTS: bool = get_bool("EMIT_BILLING_EVENTS", False)
"""Print each billing event (opteryx/managers/billing) to stdout as one JSON line
with `severity` BILLING, for the log pipeline to ingest. Off by default, so local
use and tests print nothing; every deployment that bills - the worker on Cloud Run
and on the VM fleet - sets it explicitly. Deliberately not a session variable: a
statement must not be able to switch its own billing off."""

MATCH_THRESHOLD: float = float(get("MATCH_THRESHOLD", 0.5))
"""Default cosine similarity at or above which `MATCH (col) AGAINST (str)` is true.

Meaningful only relative to the ACTIVE EMBED capability — the score distributions of two
embedders are not comparable. Under the core static-hash EMBED (lexical, not semantic)
scores are bimodal at 1.0 and ~0, so any value in (0.3, 1.0] makes MATCH a case-insensitive
exact match. Under a semantic capability (MiniLM) no value separates related from
unrelated text - their scores overlap (measured 2026-12-05 over 980 tarchia facts: relevant
p10 0.47 / p50 0.63, best irrelevant p50 0.55) - so rank by similarity and use the threshold
only as a floor; the worker and OData images set 0.3. Tune per embedder with
`SET match_threshold`.
"""

WRITE_COALESCE_ROWS: int = int(get("WRITE_COALESCE_ROWS", 65536))
"""Row-count target every data-file sink (DataFileStream: INSERT/CTAS/RMV,
UPDATE/DELETE/MERGE, OPTIMIZE)
coalesces arriving morsels up to before writing each parquet ROW GROUP of the
open data file. One batch is one row group, so this IS the written row-group
size; the writer then groups row groups into column-major blocks of 4
(docs/PARQUET_GROUPED_COLUMN_MAJOR_DESIGN.md). Clamped in the sink to rugo's
`DEFAULT_ROWS_PER_ROW_GROUP` (65536, the engine's measured best morsel size),
so a SET past the ceiling gets the ceiling. Tune per workload with
`SET write_coalesce_rows`."""

LIKE_SELECTIVITY_DECAY: float = float(get("LIKE_SELECTIVITY_DECAY", 0.7))
"""Geometric decay applied per-position when estimating infix `LIKE '%needle%'`
selectivity from a column's char-class statistics (see
the decayed char-class estimator in src/cpp/planner/selectivity.hpp).
0.7 is the value validated offline against 371K real NVD VARCHAR rows (see
scratch/like_selectivity's report) — lower values discount later needle
characters faster, blunting how far a long needle can drive the estimate
toward zero. Tune per deployment with `SET like_selectivity_decay`."""

DISABLE_RUNTIME_MINMAX_JOIN_FILTER: bool = get_bool(
    "DISABLE_RUNTIME_MINMAX_JOIN_FILTER", False
)
"""Turn OFF runtime min/max join filters — the observed ordinal range of a
join's build keys, handed to the probe-side scan's row-group zone map so row
groups that provably hold no matching row are never read
(docs/RUNTIME_MINMAX_FILTER_DESIGN.md).

Named for the state the caller probably does not want, per variables.py's
convention for feature flags, and mirrored as the session variable
`disable_runtime_minmax_join_filter` so it can be flipped per query.

The filter is pure pruning: disabling it can only make a query read MORE, never
return a different answer. That is exactly what the switch is for — the oracle
gate runs every eligible shape both ways and asserts the results are identical
(tests/integration/test_runtime_minmax_join_filter.py) — and it is also how to
attribute a measurement, since the plan-time correlated filter pushes range
predicates onto the same scans."""

DISABLE_STATISTICS_COVERAGE: bool = get_bool("DISABLE_STATISTICS_COVERAGE", False)
"""Turn OFF statistics coverage — answering the row groups of an ungrouped
aggregate's scan whose footer statistics prove EVERY row satisfies the predicate
from those statistics at plan time, instead of reading them
(docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7).

Mirrored as the session variable `disable_statistics_coverage`. Off reads every
row group the pruning keeps; the answer must be identical either way, which is
what the on/off oracle asserts and what makes the off arm the honest baseline."""

DISABLE_TOPN_RUNTIME_BOUNDARY: bool = get_bool("DISABLE_TOPN_RUNTIME_BOUNDARY", False)
"""Turn OFF the Top-N runtime boundary — the running n-th best leading-key value of
a `... ORDER BY k LIMIT n` query, fed back into the parquet scan below it so row
groups whose footer statistics prove they cannot reach the result are never read
(docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md).

Named for the state the caller probably does not want, per variables.py's
convention for feature flags, and mirrored as the session variable
`disable_topn_runtime_boundary` so it can be flipped per query.

Pure skipping: disabling it can only make a query read MORE, never return a
different answer — which is what the on/off oracle
(tests/integration/test_topn_runtime_boundary.py) asserts, and what makes the off
arm the honest baseline for measuring it."""

VALIDATE_OPTIMIZER_PLANS: bool = get_bool("VALIDATE_OPTIMIZER_PLANS", False)
"""Debug guardrail: when set, the optimizer checks plan structural invariants
after every strategy and raises (naming the offending strategy) on corruption.
Off by default — adds per-strategy validation cost only when enabled."""

OPTERYX_TRACE: bool = bool(get("OPTERYX_TRACE", "").lower() in ("1", "true", "yes"))
"""Arm the native execution-trace span waterfall for the span of one query
(docs/EXECUTION_TRACING_DESIGN.md). When true, IO/operator spans are recorded
natively and retrievable via :func:`~opteryx.query_session.Session.trace`.
Truncation (per-thread span arena capacity) is controlled by
``OPTERYX_TRACE_ARENA_SPANS``, not a sampling rate — see
draken/core/trace.hpp's trace_arena_capacity()."""
OPTERYX_DISABLE_GC_DURING_QUERY: bool = str(
    get("OPTERYX_DISABLE_GC_DURING_QUERY", "0")
).lower() in (
    "1",
    "true",
    "yes",
)
"""Disable Python cyclic GC while tabular query results are being consumed.

Diagnostic setting for stall analysis. When enabled, GC is disabled when query
execution starts and restored when result iteration completes.
"""
MAX_CONSECUTIVE_CACHE_FAILURES: int = int(get("MAX_CONSECUTIVE_CACHE_FAILURES", 10))
"""Maximum number of consecutive cache failures before disabling cache usage."""

MAX_RECURSION_ITERATIONS: int = int(get("MAX_RECURSION_ITERATIONS", 1000))
"""Iteration ceiling for a WITH RECURSIVE fixpoint (docs/RECURSIVE_CTE_DESIGN.md).
A recursive term that has not converged by this many passes fails loud — never a
truncated result. A cycle under UNION ALL recurs forever by definition; this is
what stops it."""

KVSTORE_LOCATION: str = str(get("KVSTORE_LOCATION", "")).strip()
"""Single-store KV location (e.g. file://, valkey://, gs://, memory://)."""

SORT_RUN_BYTES: int = int(get("SORT_RUN_BYTES", 1024 * 1024 * 1024))
"""Input bytes an ORDER BY sorts in memory before writing a sorted run to spill and
starting the next (docs/SORT_SPILL_DESIGN.md; ruled 2026-11-01). Counted as the sort
receives its input, so ~1 GiB of dictionary-shaped strings is several GiB once sorted.
Also what the merge may hold open: runs whose row groups together exceed it are merged
in more than one pass, each an extra read and write of the runs it combines.
A sort that reaches it with spill unconfigured (KVSTORE_LOCATION) fails loud."""

GROUPBY_SPILL_BYTES: Optional[int] = (
    None if get("GROUPBY_SPILL_BYTES") is None else int(get("GROUPBY_SPILL_BYTES")))
"""Bytes of group state a GROUP BY queues in memory before it writes further windows to
spill and merges them back one hash partition at a time (ruled 2026-11-12). The queue
itself stays in memory, so this is what the GROUP BY holds, not what it frees. Unset,
the budget is (container - 11 GiB) / 2, floored at container / 16, where container is
the cgroup limit when set, else physical RAM (ruled 2026-11-18, superseding an eighth).
Headroom, not a fraction: what else a query holds (the 4 GiB cache reserve, scans,
joins, allocator retention) is roughly fixed, so a fraction small enough for a 14.5 GiB
node (1.75 GiB here) spills on a 32 GB box that has room (10 GiB here, above every
ClickBench query's state; Q32 is 6.41 GiB). The budget counts key and aggregate-state
bytes and the store holds about 1.66x that: measured 2026-11-12 on TPC-H SF100 Q18
(4.51 GiB of state), charged peak = ~4.8 GB + ~2 GB per GiB of budget (1.8 GiB -> 8.54 GB,
3.6 GiB -> 12.79 GB, unspilled 13.19 GB). 0 = never spill. Only fixed-width aggregates spill (COUNT, SUM, AVG, numeric
MIN/MAX, STDDEV/VAR, CORR); a GROUP BY with any other aggregate stays in memory. A
spillable GROUP BY that reaches the budget with spill unconfigured (KVSTORE_LOCATION)
fails loud.
The same budget bounds an ungrouped COUNT(DISTINCT)'s value-hash sets (all its
COUNT(DISTINCT)s together, ~42 B per distinct value): past it the workers write their
sets to spill and finalize unions them one hash partition at a time; unconfigured, it
fails loud. SUM/AVG/... (DISTINCT) carry values and stay in memory."""

COMPACTION_DISK_BYTES: int = int(get("COMPACTION_DISK_BYTES", 25 * 1024 * 1024 * 1024))
"""How much an `OPTIMIZE TABLE x FINAL` pass may sort, in the manifest's uncompressed
estimate - an upper bound on the lz4 sort spill that pass writes to local disk
(ruled 2026-11-04, sized for the 4 vCPU / 16 GB / 25 GB-disk worker)."""

SORTED_MERGE_BYTES: Optional[int] = (
    None if get("SORTED_MERGE_BYTES") is None else int(get("SORTED_MERGE_BYTES")))
"""How many bytes of decoded row groups a sort-aware OPTIMIZE may hold when it merges
input files that are each already sorted on the key, instead of sorting them
(docs/COMPACTION_SORTED_MERGE_DESIGN.md, D-5). It holds one row group per file, two
when k x 2 x the largest row group fits (read-ahead 1); a pass where even one per
file does not fit is sorted. Unset: an eighth of the container (cgroup limit when
set, else physical RAM) - 832 MiB on the 6.5 GiB node, 1.8 GiB on the 14.5 GiB one."""

PARQUET_WRITE_NARROW_CHUNK_BYTES: int = int(get("PARQUET_WRITE_NARROW_CHUNK_BYTES", 0))
"""Per-column block size for every parquet data file the engine writes (INSERT,
CTAS, MERGE, OPTIMIZE): columns whose first block's largest encoded chunk is at or
below this many bytes are written as long byte-adjacent runs, the rest in blocks
of four row groups (rugo `narrow_chunk_bytes`; docs/PARQUET_WRITE_FOR_READ_SPEED.md
§4.5-4.7). 0 (default) = off, the grouped layout every file has today. The
measured and ruled value is 32768. With it on, every file written carries the
value in its footer (`rugo.narrow_chunk_bytes`), and OPTIMIZE treats a file whose
footer does not carry the current value as needing a rewrite, so existing data
moves to the layout one pass at a time (FINAL: as much as its disk budget
holds). Must be >= 0."""
if PARQUET_WRITE_NARROW_CHUNK_BYTES < 0:
    raise ValueError(
        f"PARQUET_WRITE_NARROW_CHUNK_BYTES must be >= 0, not {PARQUET_WRITE_NARROW_CHUNK_BYTES}")

PARQUET_WRITE_NARROW_HELD_BUDGET_BYTES: int = int(
    get("PARQUET_WRITE_NARROW_HELD_BUDGET_BYTES", 256 * 1024 * 1024))
"""The writer's memory for held narrow chunks when PARQUET_WRITE_NARROW_CHUNK_BYTES
is on (rugo `narrow_held_budget_bytes`): runs are whole-file while they fit and
close at a block boundary when they would not. Peak held memory per open file is
at most this plus one block's narrow chunks. 256 MiB holds a 4.6 GiB hits file to
256 MiB with one extra run boundary (§4.7.1). 0 = no budget. Read only when the
layout is on."""
if PARQUET_WRITE_NARROW_HELD_BUDGET_BYTES < 0:
    raise ValueError(
        "PARQUET_WRITE_NARROW_HELD_BUDGET_BYTES must be >= 0, not "
        f"{PARQUET_WRITE_NARROW_HELD_BUDGET_BYTES}")

KVSTORE_KEY_PREFIX: str = str(get("KVSTORE_KEY_PREFIX", "")).strip()
"""Optional global key prefix applied to configured KV stores."""

KVSTORE_LAYERS: list[typing.Any] = parse_json(get("KVSTORE_LAYERS", ""), default=[])
"""Optional layered KV definition (JSON list/dict) used by `create_kv_store(None)`."""

KVSTORE_PREWARM_MEMORY_POOLS: bool = str(get("KVSTORE_PREWARM_MEMORY_POOLS", "1")).lower() in (
    "1",
    "true",
    "yes",
)
"""Pre-create global memory:// pools from configured KV layers at startup."""

# GCP project ID - for Google Cloud Data
GCP_PROJECT_ID: str = get("GCP_PROJECT_ID")

_parquet_local_io_workers_raw = str(get("PARQUET_LOCAL_IO_WORKERS", "auto")).strip().lower()
if _parquet_local_io_workers_raw not in ("auto", "") and not _parquet_local_io_workers_raw.lstrip(
    "-"
).isdigit():
    raise ValueError(
        f"Invalid PARQUET_LOCAL_IO_WORKERS: {_parquet_local_io_workers_raw!r}. "
        "Expected a positive integer or 'auto'."
    )
PARQUET_LOCAL_IO_WORKERS: int = (
    int(_parquet_local_io_workers_raw)
    if _parquet_local_io_workers_raw.lstrip("-").isdigit()
    else 0
)
"""Worker threads for local-filesystem Parquet reads (mmap path, IO is near-free from OS cache).

**Softcoded by default**: unset / "auto" / an impossible value (0 or less) is stored as
0 here, and `resolve_parquet_local_io_workers` derives the effective width at CALL time
as the larger of `cpu - 2` and 80% of the host, overlapping the execution width. **An explicit positive integer is HONOURED
EXACTLY.**

Override via the env var to tune per deployment, or SET `parquet_local_io_workers` per
query; either is taken as-is."""


def resolve_parquet_local_io_workers(requested: Optional[int] = None) -> int:
    """Effective local-Parquet IO width. Unset/"auto"/<=0 is softcoded as
    ``max(4, cpu - 2, floor(0.8 * cpu))``; an explicit positive request is HONOURED EXACTLY.

    Same derivation as the execution width (`resolve_max_execution_workers`), and the two
    OVERLAP by design (architect ruling 2026-09-23). The reserve is two cores, shrunk to
    20% of the host below 10 vCPU where two cores would be too large a share (architect
    ruling 2026-09-25: plain 80% measured ~7% slower on the 16-vCPU wrenchy-bench box,
    parallel utilisation 11.6 -> 10.7 cores at unchanged CPU-seconds). There is no cap.

    The floor is 4 (architect, 2026-08-28), NOT the historic 8: that floor previously held
    a <=8 vCPU host at 8 IO threads while execution collapsed to 1 — the exact
    oversubscription measured to cost 4.8x on a 2-core box. It is wider than the
    execution floor of 2 because these threads block on the page cache rather than
    burning CPU.

    ⛔ With engine-pool sharing disabled (`pool=None` at the native scan sites) this is
    the scan's own DECODE pool width, not just IO — decompress + materialize run here.
    """
    if requested is None:
        requested = PARQUET_LOCAL_IO_WORKERS
    requested = int(requested)
    if requested <= 0:
        cpu = _host_cpu_count() or 1
        return max(4, cpu - 2, (cpu * 4) // 5)
    return requested


PARQUET_GCS_IO_WORKERS: int = int(get("PARQUET_GCS_IO_WORKERS", 16))
"""Worker threads for GCS/HTTP Parquet reads.

This USED to default to 128, on the reasoning that "each range read pays network
RTT, so high concurrency wins". That reasoning is WRONG for this workload and the
default was measured to be the worst value in its own range.

Production sweep (2026-07-24, `SELECT COUNT(WatchID) FROM benchmarks.clickbench.hits`
— 99 files, 396 row groups, 792 MB, 3 runs/point, identical bytes throughout):

    workers   median   avg dl/row group   throughput
        128   18.66s          4507 ms      42.4 MB/s   <- the old default
         64   16.33s          2188 ms      48.5 MB/s
         32   16.29s          1178 ms      48.6 MB/s
         20   14.67s           761 ms      54.0 MB/s
         16   12.52s           631 ms      63.3 MB/s   <- optimum
          8   13.20s           438 ms      60.0 MB/s

An INTERIOR optimum: below it you are submission-limited against 396 row groups,
above it the extra streams do not add bandwidth — they divide the SAME aggregate
into thinner, more contended slices. Aggregate never exceeded ~64 MB/s at ANY
setting, which looks like the instance's network ceiling rather than anything the
engine controls; more concurrency cannot buy past it, so it only costs.

Caveats before treating 16 as universal. It was measured on ONE query shape
(single narrow int64 column, download-bound — decode stayed at 2-3ms/row group
throughout, so decode parallelism never mattered), and in a window where ~63 MB/s
was reachable; a later session saw the same config yield only ~51 MB/s, and
run-to-run noise of +/-13% has been observed. Re-baseline IN-SESSION before
trusting a small difference. Larger row groups, wider projections, or a bigger
instance could all move the optimum — override via the env var per deployment."""

# HTTP client tuning for remote (GCS/HTTP) Parquet range reads — mirrors the C++
# defaults baked into src/cpp/http_client.cpp so the Python-side code default and
# the native fallback (when no query resolves a SET override) never disagree.
HTTP_MAX_CONNECTIONS_PER_HOST: int = int(get("OPTERYX_HTTP_MAX_HOST_CONNECTIONS", 3))
"""Per-host concurrent-connection cap for get_many() batches. See http_client.cpp's
http_max_host_connections_env() for the empirical justification of the default."""

HTTP_MAX_RETRIES: int = int(get("OPTERYX_HTTP_MAX_RETRIES", 2))
"""Retry budget for transient HTTP/transport failures (5xx, 429, connect/timeout/recv errors)."""

HTTP_STALL_MS: int = int(get("OPTERYX_HTTP_STALL_MS", 5000))
"""A remote transfer (REST or DirectPath) fails, retryably, when no byte arrives for this
long. A busy link that is moving bytes never trips it, whatever the request's size."""

HTTP_CEILING_MS: int = int(get("OPTERYX_HTTP_CEILING_MS", 30000))
"""A remote read fails, retryably, at this age however it is progressing. Queries on the VM
deployment take milliseconds to seconds; a read still running here has failed the query."""

HTTP_CONNECT_MS: int = int(get("OPTERYX_HTTP_CONNECT_MS", 2000))
"""A REST connection (TCP + TLS) must be up within this long."""

for _name, _ms in (("OPTERYX_HTTP_STALL_MS", HTTP_STALL_MS), ("OPTERYX_HTTP_CEILING_MS", HTTP_CEILING_MS),
                   ("OPTERYX_HTTP_CONNECT_MS", HTTP_CONNECT_MS)):
    if _ms <= 0:
        raise ValueError(f"{_name} must be a positive number of ms, not {_ms}")

DISABLE_HTTP_MULTIPLEXING: bool = get_bool("OPTERYX_HTTP_DISABLE_MULTIPLEXING", False)
"""Turn OFF HTTP/2 multiplexing (CURLOPT_PIPEWAIT) for get_many() batches.

Default False — multiplexing ON. Without PIPEWAIT libcurl opens a connection per
range instead of carrying them all on one h2 connection; measured on production
GCS, forcing a single connection was 9.0% faster at 8 columns and 11.5% at 20,
with throughput flat across range counts where a wide cap degraded. See
HttpTuning::use_multiplexing in src/cpp/http_client.hpp for the full numbers.
Set True only to A/B against the old behaviour."""

GCS_TRANSPORT: str = str(get("GCS_TRANSPORT", "rest")).lower()
"""How gs:// object ranges are read: `rest` (default, the JSON/XML API through
Google's front end) or `grpc` (DirectPath: gRPC over ALTS straight to the storage
backends, docs/GCS_DIRECTPATH_READS_DESIGN.md). Per process, read when each scan is
planned. `grpc` works only on GCE in the bucket's region with an attached service
account; when DirectPath cannot be reached the scan RAISES - it never falls back
to REST. Footers and READ_* (anonymous) reads stay on REST."""
if GCS_TRANSPORT not in ("rest", "grpc"):
    raise ValueError(f"GCS_TRANSPORT must be 'rest' or 'grpc', not {GCS_TRANSPORT!r}")

GCS_GRPC_CONNECTIONS: int = int(get("GCS_GRPC_CONNECTIONS", 8))
"""ALTS connections in the process-wide DirectPath pool (GCS_TRANSPORT=grpc). Each
has one native I/O thread that decrypts and parses, measured at ~550 MB/s; on a
16 vCPU VM, 4/8/16 connections moved 2.3/5.5/7.0 GB/s at 64 ranges in flight
(2026-11-01). The default is set from the engine ladder."""
if GCS_GRPC_CONNECTIONS < 1:
    raise ValueError(f"GCS_GRPC_CONNECTIONS must be >= 1, not {GCS_GRPC_CONNECTIONS}")

HTTP_PIPEWAIT: bool = get_bool("OPTERYX_HTTP_PIPEWAIT", False)
"""Enable CURLOPT_PIPEWAIT on get_many() handles.

Default False = historical behaviour. INDEPENDENT of DISABLE_HTTP_MULTIPLEXING:
libcurl already defaults CURLMOPT_PIPELINING to multiplex, so multiplexing was
always on; PIPEWAIT additionally makes each batch WAIT for the first connection
to negotiate h2 before the rest proceed. get_many() drives one persistent CURLM
per thread (thread_multi in src/cpp/http_client.cpp), so warm connections are
reused across that thread's batches; but on a batch that finds no warm
connection (the thread's first batch, or after the server closed idle ones)
PIPEWAIT pays a serialised handshake instead of letting handshakes overlap.
Opt-in until measured to be a net win."""

DISABLE_HTTP2: bool = get_bool("OPTERYX_HTTP_DISABLE_HTTP2", False)

PARQUET_IO_COALESCE_WASTE_RATIO: float = float(get("PARQUET_IO_COALESCE_WASTE_RATIO", 0.10))
"""Merge a row group's adjacent column-chunk range GETs while the bytes THROWN
AWAY stay within this fraction of the bytes actually needed.

Parquet stores a row group's column chunks contiguously, so a wide projection is
one unbroken extent that was previously issued as N separate range GETs — 105
columns of ClickBench `hits` = 105 requests per row group, where merging all of
them wastes 0.000%% of the bytes. 0.0 = merge only exactly-touching chunks
(byte-neutral). Sparse projections self-limit: skipping a fat column you did not
select blows the budget and splits the run."""

PARQUET_IO_COALESCE_MAX_BYTES: int = int(get("PARQUET_IO_COALESCE_MAX_BYTES", 8 * 1024 * 1024))
"""Ceiling on a single coalesced range GET; 0 = unbounded. Default 8 MB.

Merging is not free past a point: one huge GET serialises what were concurrent
transfers. Measured against GCS, 1x16MB took 1.05s where 8x2MB took 0.79s for
identical bytes — so this bounds how far a run may merge.

8 MB is the measured safe point. Local bench (8 files x 4 row groups x 100
columns, 1.95 GB) against dev/throttle_server.py's PER-CONNECTION bandwidth
cap — the regime most hostile to merging, since fewer connections means less
aggregate throughput there:
    no coalescing   7.76s   3200 requests
    8 MB cap        7.35s    256 requests   <- fewer requests AND faster
    4 MB cap        7.51s    512 requests
    unbounded      16.49s     32 requests   <- collapses concurrency
Bytes fetched were byte-identical across every row (1,947,017,170), because a
row group's column chunks are contiguous — merging them wastes nothing.
Unbounded wins on an UNCAPPED link (0.60s vs 0.90s) but is 2x worse here, so
the default is bounded until production tells us which regime it is in."""

PARQUET_IO_COALESCE_GAP_BYTES: int = int(get("PARQUET_IO_COALESCE_GAP_BYTES", 512 * 1024))
"""Merge two remote byte runs whose gap is at most this many bytes, whatever the
waste ratio says (still bounded by PARQUET_IO_COALESCE_MAX_BYTES). 0 = off.
Default 512 KiB (architect, 2026-10-30), set from the GCS measurement below.

The waste ratio is RELATIVE: it prices thrown-away bytes against useful ones and
never against what a range GET costs. PageIndex page pruning is where that bites:
it cuts a column chunk into [dictionary page][pruned hole][kept pages], the hole
is large next to the few kept bytes, and every pruned column becomes two GETs
where it was one. A gap smaller than (round-trip time x per-request bandwidth)
is cheaper to fetch than to skip — that product is this knob, and it is
REGIME-dependent (HTTP/1.1 with few connections pays each extra GET in full;
HTTP/2 multiplexing overlaps them), so it is SET-able like the ratio.

Measured 2026-10-09, dev/throttle_server.py (20 ms RTT, 100 Mbps/connection,
HTTP/1.1, 3 connections), 20 ClickBench files at 64 KiB pages, hot medians vs 0:
    gap      SELECT * clustered   SELECT * sorted   wide GROUP BY   others
    64 KiB   0.28 (288->55 GETs)  0.43              1.01            flat
    256 KiB  0.26                 0.41              1.15            flat
    1 MiB    0.38                 0.55              1.92            flat
Past ~256 KiB it re-buys the bytes page pruning removed — on that rig's 12.5 MB/s
link, which is ~17x slower per connection than GCS.

Measured 2026-10-30, GCS from an n4a-standard-4 in us-east1 (curl CLI, HTTP/2,
reused connection): first byte ~30 ms at every size, ~220 MiB/s per stream,
~260 MiB/s aggregate across parallel streams. Break-even gap = latency x rate:
~6.5 MiB for one stream alone, ~0.5 MiB at 16 requests in flight (the aggregate
cap shares the bandwidth, the latency overlaps). 512 KiB is the concurrent end
of that range. Umbra's AnyBlob paper (VLDB 2023) gets ~1.5 MiB on S3 by the
same rule (similar latency, ~50 MiB/s per request)."""

SKENE_IO_COALESCE_WASTE_RATIO: float = float(get("SKENE_IO_COALESCE_WASTE_RATIO", 0.10))
"""Skene's own range coalescer (design R12, docs/SKENE_V3_FORMAT_DESIGN.md): merge
a v3 scan's planned ranges while the bytes THROWN AWAY stay within this fraction of
the bytes needed.

A v3 file is column-major, so one column over one block of row groups is already
ONE range; this decides whether ranges of DIFFERENT columns (separated by a
directory block or an unread column) or of row groups split by pruning are merged
too. The same rule as the parquet coalescer, with its own knob because the two
formats' layouts leave different gaps. 0.0 = merge only ranges that touch
(byte-neutral). Default: parquet's measured value."""

SKENE_IO_COALESCE_MAX_BYTES: int = int(get("SKENE_IO_COALESCE_MAX_BYTES", 8 * 1024 * 1024))
"""Ceiling on one merged skene range; 0 = unbounded. Default: parquet's measured
8 MB — one huge request serialises what were concurrent transfers."""

PARQUET_IO_IN_FLIGHT_LIMIT: int = int(get("PARQUET_IO_IN_FLIGHT_LIMIT", 0))
"""ABSOLUTE cap on row groups submitted but not yet consumed. 0 = auto
(`workers + 2`, the historical formula).

Deliberately absolute, not a delta: the whole point is to test "many threads,
SHALLOW window", which as a delta requires a NEGATIVE headroom — and that was
exactly the case that silently failed to apply (production cell: workers=128,
headroom=-110 still reported peak concurrency 134, i.e. it fell back to +2).

Worker count currently governs two separate things — how many row groups download
concurrently (threads) and how deep the submission window runs ahead of the
consumer. The 128→16 worker sweep could not tell which of those produced the 33%
win because they move together; this splits them. It also sizes the IO pool
(`est_rg * (in_flight_limit + 1)`), so raising it costs memory linearly."""

PARQUET_IO_FETCH_AHEAD: int = int(get("PARQUET_IO_FETCH_AHEAD", 64))
"""Remote fetch-ahead depth: a dedicated pool of N threads that ONLY issue the
row-group range GETs, so requests in flight are decoupled from the decode thread
count. 0 = off = the coupled path, byte-for-byte. Default 64 (architect, 2026-09-13,
from the production sweep: 48-64 was the optimum, 128 and 256 ran SLOWER than off;
the earlier 128 default from the 2026-09-12 live trial was a regression).
Only remote scans arm it; a local-only scan never starts the pool.

Why: `ParquetIOPipeline::decode_row_group` fetches AND decodes on one thread, so
concurrent fetches == `parquet_gcs_io_workers`, by construction — the submission
window (`parquet_io_in_flight_limit`) never bound. Dev rig, dev/throttle_server.py
at rtt=50ms / 100 Mbps per connection, 240 row groups, 79 MB, A/A floor 0.9996:

    workers=4, window 6 -> 64 (coupled)        4.70s -> 4.45s   (window: inert)
    workers=4 -> 32 (coupled)                  4.70s -> 1.31s   (threads move it)
    workers=4, fetch_ahead=32, window=48       0.74s            (5.5x vs coupled)
    workers=4, fetch_ahead=4                   5.42s            (SLOWER — rejected)

That is the LATENCY regime. Production Cloud Run -> GCS is bandwidth-capped at
~64 MB/s (`parquet_gcs_io_workers` docstring), where more requests in flight buy
much less; the 64 default came from the production sweep, not from this rig.

Rules enforced at plan time (ValueError, never silently inert): the depth must
EXCEED `parquet_gcs_io_workers`, and an explicit `parquet_io_in_flight_limit`
must not be smaller than the depth. With the window on auto it widens to
`max(workers, fetch_ahead) + 2`. Memory: each in-flight row group holds its
COMPRESSED bytes from fetch until decode, on top of the decode pool reservation.
The pipeline reports the depth it actually runs as `fetch_ahead_depth` and the
bytes a cancel threw away as `prefetch_discarded_bytes` (io_scan_diagnostics).

This is the DEPTH only. Whether a given scan is big enough to arm it is
`PARQUET_IO_FETCH_AHEAD_MIN_BLOCKS` below, a separate knob — so a scan whose
`fetch_ahead_depth` reads 0 with a non-zero depth set here was gated, not
ignored."""

PARQUET_IO_FETCH_AHEAD_MIN_BLOCKS: int = int(get("PARQUET_IO_FETCH_AHEAD_MIN_BLOCKS", 48))
"""Minimum number of REMOTE fetch blocks a scan must have (after pruning)
before `PARQUET_IO_FETCH_AHEAD` is armed; 0 = no minimum. Blocks are counted
in 256k-ROW UNITS: a fetch block of up to 262,144 kept rows is one, a longer
one is ceil(rows / 262,144).

A fetch block is the unit the fetch stage issues — the kept row groups of one
block of one file, fetched as one coalesced batch
(docs/PARQUET_GROUPED_COLUMN_MAJOR_DESIGN.md). The production sweep that put the
optimum at 48-64 was made when a fetch unit was one 256k-row row group; counting
in that unit keeps the calibration on every layout: a block of four 64k row
groups is one unit, a row-major 64k file counts one per row group, and a file
whose blocks are LONGER than 256k rows — the per-column layout's narrow runs
(docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.5 items 3-4, §4.6) or 64-row-group
blocks — counts the work it carries instead of looking like a handful of
blocks. Counted as plain blocks, a scan of a few long runs ran the coupled path
with at most `workers` requests in flight (hits Q01 at blocks of 64: 0.53 s
coupled, 0.31 s armed; §4.4). Tune per session with
`SET parquet_io_fetch_ahead_min_blocks`."""

PARQUET_IO_BYTE_WINDOW: bool = str(get("PARQUET_IO_BYTE_WINDOW", "true")).strip().lower() in (
    "1", "true", "yes", "on")
"""Remote native scans admit fetch blocks against a BYTE window beside the
row-group submission window (`max(workers, fetch_ahead) + 2` row groups): a block
goes in while either has room. The byte window is the scan's own arena less one
row group's estimate (the arena is `2 × largest projected row group × (window +
1)`, floored at 256 MiB), so it never admits more than the arena was reserved
for. Where the arena is not floored — a wide projection — the two windows agree
and nothing changes. Where it is floored — a narrow projection — a fetch block of
many byte-small row groups no longer fills the row-group count by itself: a
narrow column's 64-row-group run used to be admitted one or two blocks at a
time, so fetch-ahead ran one request per file whatever its depth
(docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.6.2 item 5, measured in §4.7.2).
False = the row-group window alone, as before. Read at import (env
`PARQUET_IO_BYTE_WINDOW`); local scans never use it."""

PARQUET_IO_BYTE_WINDOW: bool = str(get("PARQUET_IO_BYTE_WINDOW", "true")).strip().lower() in (
    "1", "true", "yes", "on")
"""Remote native scans admit fetch blocks against a BYTE window beside the
row-group submission window (`max(workers, fetch_ahead) + 2` row groups): a block
goes in while either has room. The byte window is the scan's own arena less one
row group's estimate (the arena is `2 × largest projected row group × (window +
1)`, floored at 256 MiB), so it never admits more than the arena was reserved
for. Where the arena is not floored — a wide projection — the two windows agree
and nothing changes. Where it is floored — a narrow projection — a fetch block of
many byte-small row groups no longer fills the row-group count by itself: a
narrow column's 64-row-group run used to be admitted one or two blocks at a
time, so fetch-ahead ran one request per file whatever its depth
(docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.6.2 item 5, measured in §4.7.2).
False = the row-group window alone, as before. Read at import (env
`PARQUET_IO_BYTE_WINDOW`); local scans never use it."""

PARQUET_FOOTER_CACHE_BYTES: int = int(get("PARQUET_FOOTER_CACHE_BYTES", 256 * 1024 * 1024))
"""Byte budget for the process-wide cache of PARSED parquet footers, which lives
across queries. Charged at each footer's parsed in-memory size, not its encoded
size. Scans share cached footers by reference, so a footer the cache evicts while
a query holds it stays alive until that query ends — the budget bounds what the
cache keeps resident, not what running queries pin. Must be positive."""

SKENE_FOOTER_CACHE_BYTES: int = int(get("SKENE_FOOTER_CACHE_BYTES", 256 * 1024 * 1024))
"""Byte budget for the engine's process-wide cache of opened skene readers (parsed
footer plus attached column directories), which lives across queries. Charged at
the ENCODED bytes each entry was built from — the footer and every attached
directory block — because the reader's parsed state is private to skene and has
no size of its own to report. Keyed by (path, size, mtime), so a rewritten file
is a new entry. Must be positive."""

CHUNK_CACHE_MEMORY_PERCENT: int = int(get("CHUNK_CACHE_MEMORY_PERCENT", 60))
"""Cross-query decompressed parquet chunk cache (C7, docs/C7_PAGE_CACHE_DESIGN.md):
the share of the CONTAINER's memory (cgroup limit when set, else physical RAM)
the cache may hold, before the reserve below is subtracted. Budget =
percent x container - CHUNK_CACHE_RESERVE_BYTES; a budget under 2 GiB turns
the cache off (small installs would only thrash). The cache also gives way to
query memory: it holds at most container - reserve - query bytes. Process-wide
(one cache per process); read at import."""

CHUNK_CACHE_RESERVE_BYTES: int = int(get("CHUNK_CACHE_RESERVE_BYTES", 4 << 30))
"""Bytes of the container held back from the chunk cache for memory the
process memory account does not see (Python, allocations under 64 KiB,
third-party libraries). See CHUNK_CACHE_MEMORY_PERCENT."""

def slab_pool_budget_for(container_bytes: int) -> int:
    """The slab pool's retained-free budget when SLAB_POOL_BUDGET_BYTES is unset: 4 GiB,
    or less on a container with under 10 GiB of headroom past that, floored at an eighth
    of the container. 14.5 GiB fleet node -> 4 GiB (the measured knee, unchanged);
    6.5 GiB small node -> 832 MiB; 8 GiB laptop -> 1 GiB."""
    return min(4 << 30, max(container_bytes - (10 << 30), container_bytes // 8))


def _container_bytes() -> int:
    from opteryx.compiled.platform import cgroup_memory_limit_bytes
    from opteryx.compiled.platform import physical_memory_total_bytes

    return cgroup_memory_limit_bytes() or physical_memory_total_bytes()


SLAB_POOL_BUDGET_BYTES: int = (
    int(get("SLAB_POOL_BUDGET_BYTES"))
    if get("SLAB_POOL_BUDGET_BYTES") is not None
    else slab_pool_budget_for(_container_bytes())
)
"""Slab pool (draken/core/slab_pool.h): the engine's allocations of 64 KiB and up
come from a process-wide pool of 2 MiB slots that are faulted in once and
recycled, huge-page backed on Linux. This is how many bytes of FREE slots the
pool keeps faulted between queries; a release past it gives pages back to the
OS (the address space stays mapped) and the next query faults them again.
Slots in use are never bounded by it. Faulted slots, used or free, are charged
to the process memory account, so the chunk cache gives way to them.
4 GiB is the knee of the measured curve (ClickBench hot sum vs the pre-pool
tree, x86, 2026-10-25: 1 GiB 0.979, 2 GiB 0.975, 4 GiB 0.968, 8 GiB 0.966,
16 GiB 0.966 - only the ~12 GB GROUP BYs Q32/Q33/Q34 move with it); it is also
memory that stays resident and charged between queries. Process-wide; read at
import.
Unset, it is sized from the container (cgroup limit when set, else physical RAM) by
`slab_pool_budget_for`: 4 GiB on the 14.5 GiB fleet node, an eighth of the container
on small ones. A fixed 4 GiB held ~4.3 GB resident between jobs on the 6.5 GiB
n4a-standard-2 node (job docs, 2026-12-07), and that node OOMed 2 s into the
next OPTIMIZE."""

SLAB_POOL_PREFAULT_BYTES: int = int(get("SLAB_POOL_PREFAULT_BYTES", 0))
"""Bytes the slab pool faults in at import, before any query, so a server pays
the first-touch cost at boot rather than on its first query. 0 = none (the pool
faults slots as the first query acquires them). Counts toward the retained
set: the pool keeps at least this much faulted. See SLAB_POOL_BUDGET_BYTES."""

IO_BUDGET_PERCENT: int = int(get("IO_BUDGET_PERCENT", 10))
"""The process-wide budget for bytes every parquet IO pipeline holds together, as a percent of
the container (the cgroup limit when set, else physical RAM): compressed row-group bytes from
fetch until decode, decoded results until the consumer pops them. One budget per process, read
at import (docs/REMOTE_READ_FLOW_CONTROL_DESIGN.md §4.2). A pipeline waits for room only while
it holds bytes its own consumer will release, so no scan stalls on what another holds. The
read-backs per scan are `memory_budget_bytes`, `memory_held_high_watermark`,
`admission_waits` and `admission_blocked_ns`. 0 = off."""
if not 0 <= IO_BUDGET_PERCENT <= 100:
    raise ValueError(f"IO_BUDGET_PERCENT must be 0-100, not {IO_BUDGET_PERCENT}")

REMOTE_BLOOM_ROUND_PERCENT: int = int(get("REMOTE_BLOOM_ROUND_PERCENT", 5))
"""The most bloom-filter bytes one scan may plan to read from REMOTE files, as a percent of the
container (the cgroup limit when set, else physical RAM). The native scan reads every planned
bloom in one concurrent round before its first fetch, and those bytes are on no memory account,
so the round has to be bounded here: files are planned in order, and a file whose blooms would
take the scan past the cap is scanned without bloom probes (a probe only prunes - leaving one out
never changes an answer). Without it a selective string lookup over a wide table fetched every
file's blooms at once - 80 files x 168 MB of l_comment blooms on tpch_sf1000.lineitem OOM-killed
a 14.5 GiB worker (2026-11-03). The read-backs per scan are `remote_bloom_bytes` and
`remote_bloom_files_over_budget`. Read at import. 0 = uncapped."""
if not 0 <= REMOTE_BLOOM_ROUND_PERCENT <= 100:
    raise ValueError(f"REMOTE_BLOOM_ROUND_PERCENT must be 0-100, not {REMOTE_BLOOM_ROUND_PERCENT}")

HTTP_MAX_REQUESTS_IN_FLIGHT: int = int(get("HTTP_MAX_REQUESTS_IN_FLIGHT", 0))
"""The most remote range reads (REST GETs and DirectPath streams) the parquet IO pipelines may
have on the wire together, process-wide; a fetch waits for room before it is issued. Read at
import (draken_io_requests_*), so a sweep is a restart per value. 0 = no cap (the default
until a fleet sweep shows a value that helps). Read-backs:
per scan `request_cap` and `request_cap_wait_ns`; per query `io_requests_cap` and
`io_requests_peak`."""
if HTTP_MAX_REQUESTS_IN_FLIGHT < 0:
    raise ValueError(f"HTTP_MAX_REQUESTS_IN_FLIGHT must be >= 0, not {HTTP_MAX_REQUESTS_IN_FLIGHT}")

"""Minimum REMOTE row groups a scan must submit before `PARQUET_IO_FETCH_AHEAD`
is armed at all; below it the scan runs the coupled path (depth 0). Counted
after row-group pruning, on the same work-item list the pipeline fetches, so a
scan pruned down to a handful of row groups is gated on what it will actually
read rather than on what the manifest listed.

Why gate at all: the depth is a THREAD COUNT, and `set_fetch_ahead` builds that
pool eagerly (io_pipeline.hpp), while the auto submission window widens to
`max(workers, fetch_ahead) + 2` and sizes the IO arena from it. A small remote
scan therefore pays the whole setup — threads plus roughly double the arena
reservation — for concurrency it has too few row groups to use.

Deliberately a SEPARATE knob from the depth, not derived from it or from the
worker count (architect, 2026-09-13). The two answer different questions: the
depth is how wide to fetch, the gate is how big a scan has to be before that
width pays. Tying them would make one unmeasurable without moving the other,
which is the mistake the worker/window sweep already made once.

0 means no minimum — arm on any remote scan, which is the pre-gate behaviour
exactly. There is no special case for it: the test is `remote row groups >=
this`. Negative is rejected at plan time.

Default 48 against a depth of 64 (architect, 2026-09-13): the gate is set BELOW
the depth deliberately. It is the size at which fetch-ahead starts paying, not
the size at which every fetch thread has its own row group — those are different
questions, which is the whole reason this is not the depth."""
"""Pin HTTP requests to HTTP/1.1. Diagnostic ONLY — this exists to measure what
HTTP/2 contributes (with multiplexing unavailable, a low connection cap should
become catastrophic rather than faster). Leaving it True forfeits multiplexing."""

_max_workers_raw = str(get("MAX_EXECUTION_WORKERS", "auto")).strip().lower()
MAX_EXECUTION_WORKERS: int = (
    int(_max_workers_raw) if _max_workers_raw.lstrip("-").isdigit() else 0
)
"""Central parallel execution scheduler width (M4). **Softcoded by default**:
unset / "auto" / an impossible value (0 or less) is stored as 0 here, and
resolve_worker_count derives the effective width from the core count,
max(2, cpu - 2, floor(0.8 * cpu)). **An explicit positive integer is HONOURED EXACTLY** — never
clamped, never silently overridden, not even to the physical core count; set 128 and
you get 128 workers (oversubscription is warned once, not reduced). Worker count is
degree-of-parallelism only — it never selects a code path (W=1 is one worker, not the
serial engine). GROUP BY parallelises by ROW-ROUTING (disjoint key bins, no merge) —
the only grouped strategy."""


def resolve_max_execution_workers(requested: Optional[int] = None) -> int:
    """Effective execution width. The SINGLE derivation of the auto branch.

    Unset/"auto"/<=0 derives ``max(2, cpu - 2, floor(0.8 * cpu))``; an explicit positive request
    is HONOURED EXACTLY. There is no cap: the old cap of 16 held a 192-vCPU ClickBench
    box to the throughput of a 16-vCPU one (architect ruling 2026-09-23). The reserve is
    two cores, shrunk to 20% of the host below 10 vCPU where two cores would be too large
    a share (architect ruling 2026-09-25: plain 80% measured ~7% slower on the 16-vCPU
    wrenchy-bench box — 12 workers instead of 14). The local Parquet decode pool takes
    the same derivation (`resolve_parquet_local_io_workers`) and the two overlap.

    The floor is 2, not 1, so a 2-vCPU host stays parallel at all.

    This exists because `max_execution_workers` must be able to state the width the
    engine ACTUALLY runs at: the system-variable table stores the resolved value (see
    FromConfig `via=` in opteryx/variables.py), not the 0 sentinel (architect,
    2026-08-28). `resolve_worker_count` in the compiler delegates its auto branch here;
    pre-resolving is idempotent through it.
    """
    if requested is None:
        requested = MAX_EXECUTION_WORKERS
    requested = int(requested)
    if requested <= 0:
        cpu = _host_cpu_count() or 1
        return max(2, cpu - 2, (cpu * 4) // 5)
    return requested

if environ.get("FEATURE_DRAKEN_DICT_EXPR_STRICT") is not None:
    import warnings
    warnings.warn(
        "FEATURE_DRAKEN_DICT_EXPR_STRICT is retired and ignored; "
        "dictionary expression execution is strict-only.",
        DeprecationWarning,
        stacklevel=2,
    )

if environ.get("FEATURE_DRAKEN_DICT_EXPR_FASTPATH") is not None:
    import warnings
    warnings.warn(
        "FEATURE_DRAKEN_DICT_EXPR_FASTPATH is retired and ignored; "
        "dictionary expression execution is strict-only.",
        DeprecationWarning,
        stacklevel=2,
    )


MANIFEST_CACHE_PATH: str = get("OPTERYX_MANIFEST_CACHE_PATH", "")
"""Directory for the on-disk manifest cache. Empty disables the cache.

Must name a real disk (e.g. a Cloud Run ephemeral volume). The container
filesystem is otherwise RAM-backed, where caching would consume the memory it
is meant to conserve, so this has no default path."""

CATALOG_LIVENESS_RECHECK_SECONDS: float = float(get("OPTERYX_CATALOG_LIVENESS_RECHECK_SECONDS", 5.0))
"""How long planning trusts a cached catalog handle before re-reading the workspace's
`$properties` document to confirm the workspace still exists.

Each re-read is a Firestore round trip, and planning made two of them per relation
before reading anything else. DROP WORKSPACE evicts the dropping process's own entry at
once; this is the window other processes can take to notice. Applies to planning only:
DDL and writes, and any caller outside planning, still re-check on every use. `0` turns
the allowance off and restores a re-check per use everywhere."""

MANIFEST_CACHE_BYTES: int = int(get("OPTERYX_MANIFEST_CACHE_BYTES", 1024 * 1024 * 1024))
"""Byte ceiling for the on-disk manifest cache."""

MANIFEST_REMOTE_LOCATION: str = str(get("OPTERYX_MANIFEST_CACHE_LOCATION", "")).strip()
"""KV store backing the shared (remote) manifest cache, e.g. `valkey://host:6379`.

Deliberately NOT `KVSTORE_LOCATION`/`KVSTORE_LAYERS`: those configure the per-query
shuffle/spill store, whose keys are scoped by query and operator and whose contents
are discarded when the query ends. The manifest cache is the opposite — content-
addressed, shared across queries, and long-lived. They are different caches with
different lifecycles and must be pointed at different places."""

MANIFEST_REMOTE_MAX_VALUE_BYTES: int = int(
    get("OPTERYX_MANIFEST_REMOTE_MAX_VALUE_BYTES", 64 * 1024 * 1024)
)
"""Largest manifest written to the remote manifest cache (`KVSTORE_LOCATION`).

Manifest size scales with a dataset's file count, and the remote tier is reached
over the network: past some size, shipping the payload to and from the cache costs
more than the object-storage read it replaces. Oversized manifests are still served
from origin and still cached on local disk — only the remote write is skipped."""

FOOTER_CACHE_PATH: str = get("OPTERYX_FOOTER_CACHE_PATH", "")
"""Directory for the on-disk Parquet footer cache. Empty disables the cache.

Sits between the in-process footer caches and the remote tier, so footers survive a
process restart (every fleet deploy). Must name a real disk, for the same reason as
`MANIFEST_CACHE_PATH`; give it its own directory, not the manifest cache's — each
cache adopts every file in its directory at startup."""

FOOTER_CACHE_BYTES: int = int(get("OPTERYX_FOOTER_CACHE_BYTES", 1024 * 1024 * 1024))
"""Byte ceiling for the on-disk footer cache; least-recently-read footers go first."""

FOOTER_REMOTE_LOCATION: str = str(get("OPTERYX_FOOTER_CACHE_LOCATION", "")).strip()
"""KV store backing the shared (remote) Parquet footer cache, e.g. `valkey://host:6376`.

Independently configured — deliberately NOT defaulted from `OPTERYX_MANIFEST_CACHE_LOCATION`.
The two caches have different key-population growth rates (footers are per-data-file, a much
larger and faster-growing population than per-snapshot manifests — see below) and a
deployment may legitimately want them on separate Valkey instances with separate eviction
budgets, or even separate infrastructure entirely. Defaulting one from the other would mean
configuring the manifest cache silently also turns on a second, differently-shaped write
load against the same server. Empty disables the tier. Same lifecycle as the manifest cache —
content-addressed by data-file path (a Parquet data file is write-once, so a cached footer can
never be stale), shared across queries, long-lived — and deliberately NOT `KVSTORE_LOCATION`,
which is the per-query spill store.

Entries are written without a TTL and are never invalidated (they cannot go stale), so the key
population grows with every data file ever scanned, including files later removed by
compaction. The deployment is expected to bound it at the server — `maxmemory` with an
`allkeys-lru`/`allkeys-lfu` policy. Size that budget for a per-data-file key population, not
a per-snapshot one — if this points at the same server as the manifest cache, the two policies
must both account for the combined load."""

FOOTER_REMOTE_MAX_VALUE_BYTES: int = int(
    get("OPTERYX_FOOTER_REMOTE_MAX_VALUE_BYTES", 4 * 1024 * 1024)
)
"""Largest footer envelope written to the remote footer cache.

A Parquet footer is small (tens to a few hundred KB); this ceiling only guards against
a pathological wide-schema footer costing more to ship to and from the cache than the
object-storage range read it replaces. Oversized footers are still fetched from origin
and cached in-process — only the remote write is skipped."""

LOCAL_STORE_ROOT: str = get("OPTERYX_LOCAL_STORE", "./.opteryx")
"""Root directory for LocalStoreConnector storage."""

# FEATURE FLAGS
class Features:
    # Feature flags are used to enable or disable experimental features.
    use_draken_ops_kernels = get_bool("FEATURE_USE_DRAKEN_OPS_KERNELS", False)
    disable_predicate_ordering = get_bool("FEATURE_DISABLE_PREDICATE_ORDERING", False)
    disable_predicate_pushdown = get_bool("FEATURE_DISABLE_PREDICATE_PUSHDOWN", False)
    disable_manifest_pruning = get_bool("FEATURE_DISABLE_MANIFEST_PRUNING", False)
    parquet_pool_reader = str(get("FEATURE_PARQUET_POOL_READER", "1")).lower() in ("1", "true", "yes")
    parquet_late_materialization = str(get("FEATURE_PARQUET_LATE_MATERIALIZATION", "1")).lower() in ("1", "true", "yes")
    skene_late_materialization = str(get("FEATURE_SKENE_LATE_MATERIALIZATION", "1")).lower() in ("1", "true", "yes")
    enable_dpccp_join_planning = get_bool("FEATURE_ENABLE_DPCCP_JOIN_PLANNING", True)

    # One kill-switch per optimizer strategy (opteryx/planner/optimizer/__init__.py's
    # OptimizerVisitor.strategies), for A/B testing a strategy against the rest of the
    # pipeline. All default False (every strategy enabled) — this changes no behaviour
    # until a specific one is set. See OptimizerVisitor._STRATEGY_DISABLE_FLAGS for the
    # strategy-class -> flag mapping this wires into.
    disable_aggregate_scan_pushdown = get_bool("FEATURE_DISABLE_AGGREGATE_SCAN_PUSHDOWN", False)
    disable_boolean_simplification = get_bool("FEATURE_DISABLE_BOOLEAN_SIMPLIFICATION", False)
    disable_compaction_planning = get_bool("FEATURE_DISABLE_COMPACTION_PLANNING", False)
    disable_constant_folding = get_bool("FEATURE_DISABLE_CONSTANT_FOLDING", False)
    disable_correlated_filters = get_bool("FEATURE_DISABLE_CORRELATED_FILTERS", False)
    disable_decorrelate_subquery = get_bool("FEATURE_DISABLE_DECORRELATE_SUBQUERY", False)
    disable_semi_join_reducer = get_bool("FEATURE_DISABLE_SEMI_JOIN_REDUCER", False)
    disable_count_first_top_groups = get_bool("FEATURE_DISABLE_COUNT_FIRST_TOP_GROUPS", False)
    disable_semi_join_pushdown = get_bool("FEATURE_DISABLE_SEMI_JOIN_PUSHDOWN", False)
    disable_cross_join_filter_pushdown = get_bool("FEATURE_DISABLE_CROSS_JOIN_FILTER_PUSHDOWN", False)
    disable_disjunction_simplification = get_bool("FEATURE_DISABLE_DISJUNCTION_SIMPLIFICATION", False)
    disable_disjunctive_domain_pushdown = get_bool("FEATURE_DISABLE_DISJUNCTIVE_DOMAIN_PUSHDOWN", False)
    disable_distinct_pushdown = get_bool("FEATURE_DISABLE_DISTINCT_PUSHDOWN", False)
    disable_distinct_scan_pushdown = get_bool("FEATURE_DISABLE_DISTINCT_SCAN_PUSHDOWN", False)
    disable_filter_implied_group_key_reduction = get_bool("FEATURE_DISABLE_FILTER_IMPLIED_GROUP_KEY_REDUCTION", False)
    disable_function_rewrite = get_bool("FEATURE_DISABLE_FUNCTION_REWRITE", False)
    disable_group_key_reduction = get_bool("FEATURE_DISABLE_GROUP_KEY_REDUCTION", False)
    disable_groupjoin = get_bool("FEATURE_DISABLE_GROUPJOIN", False)
    disable_join_algorithm = get_bool("FEATURE_DISABLE_JOIN_ALGORITHM", False)
    disable_join_condition_hoist = get_bool("FEATURE_DISABLE_JOIN_CONDITION_HOIST", False)
    disable_join_elimination = get_bool("FEATURE_DISABLE_JOIN_ELIMINATION", False)
    disable_join_key_materialization = get_bool(
        "FEATURE_DISABLE_JOIN_KEY_MATERIALIZATION", False
    )
    disable_join_disjunct_tagging = get_bool("FEATURE_DISABLE_JOIN_DISJUNCT_TAGGING", False)
    disable_explicit_join_chain_lowering = get_bool(
        "FEATURE_DISABLE_EXPLICIT_JOIN_CHAIN_LOWERING", False
    )
    disable_join_planning = get_bool("FEATURE_DISABLE_JOIN_PLANNING", False)
    disable_outer_join_simplification = get_bool(
        "FEATURE_DISABLE_OUTER_JOIN_SIMPLIFICATION", False
    )
    disable_join_rewrite = get_bool("FEATURE_DISABLE_JOIN_REWRITE", False)
    disable_jsonl_nested_extraction = get_bool("FEATURE_DISABLE_JSONL_NESTED_EXTRACTION", False)
    # EXPERIMENT 2026-10-02: build a nested `->>` JSONL column Dict-shaped in rugo's scan
    # (ParseContext::intern_nested_text). Not an optimizer strategy — read by the compiler.
    disable_jsonl_nested_dict = get_bool("FEATURE_DISABLE_JSONL_NESTED_DICT", False)
    disable_length_only_column = get_bool("FEATURE_DISABLE_LENGTH_ONLY_COLUMN", False)
    disable_parquet_variant_extraction = get_bool(
        "FEATURE_DISABLE_PARQUET_VARIANT_EXTRACTION", False
    )
    # A `->>` path ending at a shredded string leaf is read as that leaf where its field's
    # `value` holds nothing (docs/parquet_variant_path_read_design.md §3). Read by pool_reader.
    disable_variant_leaf_passthrough = get_bool("FEATURE_DISABLE_VARIANT_LEAF_PASSTHROUGH", False)
    # CAST(<path> ->> AS INT64) read from the shredded integer leaf where footers prove it (§5).
    disable_variant_typed_path = get_bool("FEATURE_DISABLE_VARIANT_TYPED_PATH", False)
    # Filters on a scan's own `->>` paths pushed into the Parquet scan (§6).
    disable_variant_path_pushdown = get_bool("FEATURE_DISABLE_VARIANT_PATH_PUSHDOWN", False)
    disable_limit_elimination = get_bool("FEATURE_DISABLE_LIMIT_ELIMINATION", False)
    disable_group_limit_key_bound = get_bool("FEATURE_DISABLE_GROUP_LIMIT_KEY_BOUND", False)
    disable_limit_files_pruning = get_bool("FEATURE_DISABLE_LIMIT_FILES_PRUNING", False)
    disable_row_id_paging = get_bool("FEATURE_DISABLE_ROW_ID_PAGING", False)
    disable_limit_pushdown = get_bool("FEATURE_DISABLE_LIMIT_PUSHDOWN", False)
    disable_operator_fusion = get_bool("FEATURE_DISABLE_OPERATOR_FUSION", False)
    disable_predicate_compaction = get_bool("FEATURE_DISABLE_PREDICATE_COMPACTION", False)
    disable_predicate_rewrite = get_bool("FEATURE_DISABLE_PREDICATE_REWRITE", False)
    disable_project_fusion = get_bool("FEATURE_DISABLE_PROJECT_FUSION", False)
    disable_projection_pushdown = get_bool("FEATURE_DISABLE_PROJECTION_PUSHDOWN", False)
    disable_redundant_cast_elimination = get_bool("FEATURE_DISABLE_REDUNDANT_CAST_ELIMINATION", False)
    disable_redundant_operations = get_bool("FEATURE_DISABLE_REDUNDANT_OPERATIONS", False)
    disable_redundant_sort_elimination = get_bool("FEATURE_DISABLE_REDUNDANT_SORT_ELIMINATION", False)
    disable_scalar_subquery_fold = get_bool("FEATURE_DISABLE_SCALAR_SUBQUERY_FOLD", False)
    disable_split_conjunctive_predicates = get_bool("FEATURE_DISABLE_SPLIT_CONJUNCTIVE_PREDICATES", False)
    disable_statistics_only_response = get_bool("FEATURE_DISABLE_STATISTICS_ONLY_RESPONSE", False)
    disable_timestamp_cast_sink = get_bool("FEATURE_DISABLE_TIMESTAMP_CAST_SINK", False)
    disable_topn_scan_pushdown = get_bool("FEATURE_DISABLE_TOPN_SCAN_PUSHDOWN", False)
    disable_window_topk_fusion = get_bool("FEATURE_DISABLE_WINDOW_TOPK_FUSION", False)


features = Features()

PARQUET_LATE_MATERIALIZATION_ABANDON_AFTER: int = int(get("PARQUET_LATE_MATERIALIZATION_ABANDON_AFTER", 5))
"""Consecutive fully-passing row groups before abandoning two-pass mode for the rest of the query."""

PARQUET_LATE_MATERIALIZATION_MAX_SELECTIVITY: float = float(
    get("PARQUET_LATE_MATERIALIZATION_MAX_SELECTIVITY", 0.7)
)
"""Skip two-pass late materialization when the manifest's cheap, file-stats-based
selectivity estimate for the pushed predicate exceeds this (i.e. the predicate is
expected to prune too little to justify the pass-1/pass-2 split). Two-pass buys
nothing when almost every row survives pass 1 -- it still pays the full cost of
decoding pass-1 columns for the whole table before pass 2 can even start, which
for a wide/string filter column can cost more memory than reading everything in
one single pass would have. Estimation failures fail open (two-pass stays
eligible) rather than silently disabling the optimization for well-behaved
predicates the estimator just doesn't model."""

SKENE_LATE_MATERIALIZATION_MAX_SELECTIVITY: float = float(
    get("SKENE_LATE_MATERIALIZATION_MAX_SELECTIVITY", 0.7)
)
"""Skip two-pass late materialization on a skene scan when the manifest's
file-stats selectivity estimate for the filter exceeds this. Same reasoning and
same default as the parquet knob above; separate because skene's two passes have
a different cost shape (whole-file decodes, no row mask) and should be tunable
without moving parquet. What this bounds on skene specifically is pass 1's live
set: one sort-key value plus one row position per SURVIVING row, held across the
barrier until the top-n boundary is known."""

SKENE_LATE_MATERIALIZATION_MIN_DEFERRED_COLUMNS: int = int(
    get("SKENE_LATE_MATERIALIZATION_MIN_DEFERRED_COLUMNS", 8)
)
"""Minimum number of projected columns NOT read in pass 1 before a skene scan is
worth splitting into two passes. This is the gate that keeps late materialization
away from the narrow-projection shapes the reader-side-filter ruling was about
(ClickBench Q25/26/27: `SELECT SearchPhrase ... ORDER BY EventTime LIMIT 10`,
where deferring one column would cost a second open and a second decode of the
pass-1 columns to save nothing). Late materialization pays when the deferred set
dominates -- the shape it was built for, Q24, defers 103 of 105 columns.

It is also what bounds the downside. Pass 2 re-decodes the pass-1 columns as part
of the projection, so the worst case (a predicate and limit so weak that every
file survives the reduction) is a full single-pass scan PLUS pass 1 -- i.e. the
regression is capped at the pass-1 columns' share of the scan, which this gate
holds small by construction."""

# fmt:on
