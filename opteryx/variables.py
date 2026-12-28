# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""System variables — the single discoverable surface for engine configuration.

Every tunable is registered here so `SHOW VARIABLES` can answer two questions:
what exists, and what is settable. A knob that is NOT in this table is invisible
to operators and users alike — `http_max_connections_per_host` (formerly the
env-only `OPTERYX_HTTP_MAX_HOST_CONNECTIONS`, sat unreachable in C++, and read
by `get_many()` only, never `get()`) is the example that proved the point.

Resolution is a three-layer chain, in increasing precedence:

    code default  ->  environment variable  ->  SET (session)

`opteryx.config` collapses the first two (`get("NAME", default)` is
default-or-env), and the defaults below are seeded FROM config, so registering a
variable here automatically inherits its env override. The third layer is `SET`,
available only for USER-owned variables.

Owner decides WHO may write the value — it is the write-side authority:
    USER     - the user can `SET` it for their session
    SERVER   - the environment variable sets it; NOT settable mid-query
    INTERNAL - the runtime decides it (detected, derived, or asserted by the
               submitting service); no one sets it by hand

Visibility decides WHO may READ it, and is an independent axis:
    UNRESTRICTED - readable by everyone
    RESTRICTED   - readable only by `platform_admin`, and additionally requires
                   that entitlement to write (see __setitem__)

RESTRICTED is enforced on BOTH read surfaces — `SHOW VARIABLES` omits the row
(variables_data.py) and `SELECT @@name` raises (see `as_column`). They must stay
in step: for a while only the first was gated, so a non-admin who could not SEE
`local_store_root` in `SHOW VARIABLES` could still read it with `SELECT
@@local_store_root`, which made RESTRICTED cosmetic for anyone who knew a name.

For variables we're creating and naming, use sensible defaults and if it's a
feature flag, name the variable for the state the user probably doesn't want -
e.g. disable_optimizer (default to False)
"""

import functools
import sys
import sysconfig
from enum import Enum
from typing import Any, Dict, Optional, Tuple, Type

from opteryx import config
from opteryx.__version__ import __build__
from opteryx.__version__ import __version__
from opteryx.compiled.platform import cgroup_memory_limit_bytes
from opteryx.compiled.platform import cpu_count as _cpu_count
from opteryx.compiled.platform import l1d_cache_bytes as _l1d_cache_bytes
from opteryx.compiled.platform import l1i_cache_bytes as _l1i_cache_bytes
from opteryx.compiled.platform import l2_cache_bytes as _l2_cache_bytes
from opteryx.compiled.platform import l2_shared_cpus as _l2_shared_cpus
from opteryx.compiled.platform import physical_memory_total_bytes
from opteryx.compiled.simd_probe import cpu_architecture
from opteryx.compiled.agg_budgets import array_agg_budget_bytes as _array_agg_budget_bytes
from opteryx.compiled.agg_budgets import cidr_agg_emit_budget_bytes as _cidr_agg_emit_budget_bytes
from opteryx.compiled.agg_budgets import cidr_agg_state_budget_bytes as _cidr_agg_state_budget_bytes
from opteryx.compiled.agg_budgets import median_budget_bytes as _median_budget_bytes
from opteryx.compiled.spill_budgets import spill_ceiling_bytes as _spill_ceiling_bytes
from opteryx.compiled.spill_budgets import spill_flush_bytes as _spill_flush_bytes
from opteryx.compiled.structures.memory_pool import chunk_cache_budget_bytes as _chunk_cache_budget_bytes
from opteryx.compiled.structures.memory_pool import slab_pool_budget_bytes as _slab_pool_budget_bytes
from opteryx.compiled.structures.memory_pool import slab_pool_prefault_bytes as _slab_pool_prefault_bytes
from opteryx.exceptions import PermissionsError, VariableNotFoundError, md_code, md_column
from opteryx.types.logical_type import BOOLEAN, FLOAT64, INT64, VARCHAR, ARRAY, VARIANT

class VariableOwner(int, Enum):
    # Manually assign numbers because USER < INTERNAL < SERVER
    SERVER = 30  # set on the server, fixed per instantiation
    INTERNAL = 20  # set by the system, can be updated by the system
    USER = 10  # set by the user, can be updated by the user


class Visibility(str, Enum):
    RESTRICTED = "restricted"  # only visible to platform administrators
    UNRESTRICTED = "unrestricted"  # visible to all users


# The entitlement that both REVEALS RESTRICTED variables in `SHOW VARIABLES` and is
# required to WRITE them. Held by the caller and asserted by the submitting service
# (see ExecutionContext.entitlements) — a user cannot `SET` themselves this, because
# `user_entitlements` is INTERNAL-owned.
#
# Visibility and VariableOwner are independent axes that BOTH gate writes: owner rank
# decides who is eligible at all, and RESTRICTED then additionally demands this
# entitlement regardless of rank. So a USER-owned RESTRICTED variable (e.g.
# `disable_optimizer`) is settable only by a platform admin, while a USER-owned
# UNRESTRICTED one (e.g. `trace`) is settable by anyone.
PLATFORM_ADMIN_ENTITLEMENT = "platform_admin"


VariableSchema = Tuple[Type, Any, VariableOwner, Visibility]


class FromConfig:
    """A default READ FROM `opteryx.config` when a session container is built —
    not frozen when this module is first imported.

    The table below is the `code default -> environment variable` layer of the
    resolution chain documented at the top of this file, and `opteryx.config`
    collapses those two. Storing `config.X` *by value* therefore froze that layer
    at the instant `opteryx.variables` was first imported — and that import is
    LAZY, on the first query, not on `import opteryx`. The result was a knob that
    lied in both directions: a change made before the first query latched forever,
    and every change after it was silently discarded.

    That is not a hypothetical. Six call sites believed they were varying a
    setting and were each measuring a single value (four DOP tests, a dev worker
    sweep, and a parquet late-materialization test), and the `disable_optimizer`
    comment further down records the same trap being hit once before and worked
    around by re-labelling the variable rather than fixing the mechanism.

    Holding the NAME defers the read to `SystemVariablesContainer.__init__`, which
    runs once per `ExecutionContext` — i.e. per session. The documented chain then
    describes what the code actually does.

    `or_else` substitutes for a falsy config value, preserving the one entry
    (`gcp_project_id`) that needed `config.GCP_PROJECT_ID or ""` to keep a `None`
    out of a VARCHAR variable.

    `via` names a resolver function on `opteryx.config` to pass the raw value
    through, for the softcoded knobs whose stored form is a sentinel rather than a
    width — `MAX_EXECUTION_WORKERS` is 0 for "auto", but the engine never runs 0
    workers. Without it the row reported 0 while execution ran 16, which is a row
    describing the engine with a number nothing ever ran at (architect ruling
    2026-08-28: if it is not running with 0 threads, it is lying if it says it is).

    The resolver is NOT a second copy of the derivation — it is the same function
    the read site calls, so the table and the engine cannot disagree, and applying
    it here is idempotent: a resolved width re-enters the read site as an explicit
    positive request and is honoured unchanged.
    """

    __slots__ = ("name", "or_else", "via")

    def __init__(self, name: str, or_else: Any = None, via: Optional[str] = None):
        self.name = name
        self.or_else = or_else
        self.via = via

    def read(self) -> Any:
        value = getattr(config, self.name)
        if not value and self.or_else is not None:
            return self.or_else
        if self.via is not None:
            return getattr(config, self.via)(value)
        return value

    def __repr__(self) -> str:  # pragma: no cover - diagnostics only
        if self.via is not None:
            return f"FromConfig({self.name!r}, via={self.via!r})"
        return f"FromConfig({self.name!r})"


def _python_version() -> str:
    """The host interpreter version, with the free-threaded build marked.

    The `t` suffix is not cosmetic: 3.14.5 and 3.14.5t are different runtimes with
    different concurrency behaviour, and a report that collapsed them would be
    useless for exactly the questions this variable exists to answer.
    """
    version = "%d.%d.%d" % sys.version_info[:3]
    if sysconfig.get_config_var("Py_GIL_DISABLED"):
        return version + "t"
    return version


@functools.cache
def _installed_version(distribution: str) -> Optional[str]:
    """The installed version of a companion distribution, or None when it is absent.

    opteryx-core depends on none of these - a deployment installs them beside the
    engine - so absence is a legitimate answer, not a failure, and None says "not
    installed" rather than inventing a version. `distributions(name=...)` is a
    lookup that yields nothing for a missing name, where `version()` would raise.

    Cached for the life of the process: the answer cannot change under a running
    interpreter, and the lookup scans every distribution on `sys.path`.
    """
    # Imported here, not at module level: `importlib.metadata` (and the `email` and
    # `zipfile` packages it pulls in) cost ~9ms, plus ~5ms for the three scans, on
    # the cold first query of every process — for three RESTRICTED variables almost
    # no query reads.
    import importlib.metadata

    found = next(iter(importlib.metadata.distributions(name=distribution)), None)
    return None if found is None else found.version


class InstalledVersion:
    """A default that is the installed version of a companion distribution,
    looked up the first time the variable is READ.

    Storing `_installed_version(...)` by value ran three site-packages scans while
    this module loaded, which happens on the first query of every process — a
    cold-start cost paid for variables that only a platform admin can read.

    Unlike `FromConfig`, this is NOT resolved when a session container is built:
    that would move the same cost to every first session instead of removing it.
    `SystemVariablesContainer._entry` resolves it on the first read through any of
    the container's read paths (`[]`, `details`, `as_column`) and stores the answer
    in place, so the value a reader sees is always the resolved one.
    """

    __slots__ = ("distribution",)

    def __init__(self, distribution: str):
        self.distribution = distribution

    def read(self) -> Optional[str]:
        return _installed_version(self.distribution)

    def __repr__(self) -> str:  # pragma: no cover - diagnostics only
        return f"InstalledVersion({self.distribution!r})"

# fmt: off
SYSTEM_VARIABLES_DEFAULTS: Dict[str, VariableSchema] = {
    # ── INTERNAL — the runtime decides these; nobody sets them by hand ──────────
    # Session identity, asserted by the submitting service at session construction.
    # UNRESTRICTED: a caller seeing their own identity is not a disclosure — it is
    # already theirs, and `SHOW USER` reports it regardless.
    "external_user": (VARCHAR, "", VariableOwner.INTERNAL, Visibility.UNRESTRICTED),
    "user_memberships": (ARRAY(VARCHAR), [[]], VariableOwner.INTERNAL, Visibility.UNRESTRICTED),
    # Platform capabilities held by the caller (e.g. `data_admin`). Defaults to EMPTY —
    # an unset entitlement list must never be read as "has everything".
    "user_entitlements": (ARRAY(VARIANT), [[]], VariableOwner.INTERNAL, Visibility.UNRESTRICTED),
    # Who pays for this session (ExecutionContext.billing_account). Distinct from
    # `external_user`: many users can bill to one account. UNRESTRICTED on the same
    # reasoning as `external_user` — it is the caller's OWN attribution, not another
    # tenant's. INTERNAL-owned, so a caller cannot re-point their own billing.
    # Never empty in practice: query_session substitutes DEFAULT_BILLING_ACCOUNT
    # when the submitting service asserts none.
    "billing_account": (VARCHAR, "", VariableOwner.INTERNAL, Visibility.UNRESTRICTED),
    # The pattern/role grants this session was handed at construction
    # (ExecutionContext.access_policies) — the same list can_perform_action reads.
    # RESTRICTED not because the caller may not see their own grants (SHOW GRANTS
    # exists precisely so they can) but because SHOW VARIABLES renders one grant
    # list into one cell, which SHOW GRANTS already answers a column at a time.
    # (It renders as JSON now — variables_data._render — so it is at least parseable
    # rather than a Python repr, but SHOW GRANTS remains the surface for this.)
    # INTERNAL-owned, so a caller cannot SET themselves a wider grant.
    "access_policies": (ARRAY(VARIANT), [[]], VariableOwner.INTERNAL, Visibility.RESTRICTED),
    # Detected from the CPU at import; there is no env var and no SET for these.
    "architecture": (ARRAY(VARIANT), cpu_architecture(), VariableOwner.INTERNAL, Visibility.RESTRICTED),
    # UNRESTRICTED: `SELECT @@version` is THE way to read the version, so hiding it
    # from SHOW VARIABLES would conceal nothing while making the two surfaces disagree.
    "version": (VARCHAR, __version__, VariableOwner.INTERNAL, Visibility.UNRESTRICTED),
    # The build counter, stamped automatically into __version__.py and monotonic, so
    # it identifies a build where the version cannot: two deployments can both report
    # 0.9.63 and be different code, and asking "is this deployment current?" then has
    # no answer. That is not hypothetical — a change was reported as missing from a
    # deployment whose `@@version` matched the tree it was missing from, and there was
    # nothing to query that would have settled it.
    #
    # INT64, not a string: monotonic means comparable, and `@@build >= 3037` is the
    # question people actually have. A VARCHAR would order "999" after "3037".
    #
    # UNRESTRICTED alongside `version`, for its reason: this identifies the ENGINE,
    # which every caller already sees the version of. It says nothing about the host,
    # so it does not belong with the RESTRICTED deployment facts below.
    "build": (INT64, __build__, VariableOwner.INTERNAL, Visibility.UNRESTRICTED),

    # ── USER — settable per session with `SET` ──────────────────────────────────
    # See docs/EXECUTION_TRACING_DESIGN.md. Read fresh per statement (query_session's
    # _execute_statements), so `SET trace TO true; SELECT ...` arms tracing for
    # that SELECT even in the same batch — unlike match_threshold (bind-time only),
    # this is read at statement-dispatch time since the native tracer's gate must
    # be armed before the driver submits, not partway through binding.
    #
    # UNRESTRICTED, deliberately: a user must be able to enable tracing on their OWN
    # query for us to debug/diagnose it — trace output describes execution shape
    # (row-group timings, operator spans), not their data or tenant, so this is not
    # a data-access grant. Do not move this to RESTRICTED without re-checking that
    # reasoning; RESTRICTED now additionally gates WRITE (see
    # SystemVariablesContainer.__setitem__), so doing so would require every
    # caller who needs a trace to hold `platform_admin`.
    "trace": (BOOLEAN, FromConfig("OPTERYX_TRACE"), VariableOwner.USER, Visibility.UNRESTRICTED),
    "match_threshold": (FLOAT64, FromConfig("MATCH_THRESHOLD"), VariableOwner.USER, Visibility.UNRESTRICTED),
    # Runtime min/max join filters (docs/RUNTIME_MINMAX_FILTER_DESIGN.md), read
    # at COMPILE time by the native plan compiler. Named for the state the caller
    # probably does not want, per this module's feature-flag convention.
    #
    # UNRESTRICTED and USER-owned: the filter is pure PRUNING — turning it off can
    # only make a query read more, never change what it returns — so letting a
    # caller disable it on their own query is a performance choice, not a
    # data-access grant, exactly like `match_threshold` above. It is settable
    # because whether it pays is a property of the DATA LAYOUT (is the probe
    # table clustered on the join key?) that the planner cannot see, and because
    # attributing a measurement needs the off arm: the plan-time correlated
    # filter pushes range predicates onto the same scans.
    "disable_runtime_minmax_join_filter": (
        BOOLEAN, FromConfig("DISABLE_RUNTIME_MINMAX_JOIN_FILTER"),
        VariableOwner.USER, Visibility.UNRESTRICTED),
    # Top-N runtime boundary (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md), read at COMPILE
    # time. USER-owned and UNRESTRICTED for the same reasons as the join filter just
    # above: it is pure skipping (off can only read more, never answer differently),
    # whether it pays is a property of the data layout (is the table clustered by
    # the sort key?), and measuring it needs the off arm.
    "disable_topn_runtime_boundary": (
        BOOLEAN, FromConfig("DISABLE_TOPN_RUNTIME_BOUNDARY"),
        VariableOwner.USER, Visibility.UNRESTRICTED),
    # Statistics coverage (docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7, P3), read at
    # COMPILE time. USER-owned and UNRESTRICTED like the two switches above: off
    # answers every row group by reading it, which must give the SAME answer -
    # that on/off oracle is how the feature is tested, and the off arm is its
    # measurement baseline.
    "disable_statistics_coverage": (
        BOOLEAN, FromConfig("DISABLE_STATISTICS_COVERAGE"),
        VariableOwner.USER, Visibility.UNRESTRICTED),
    # Bind-time only (see binder.py's COMPARISON_OPERATOR handling), same
    # capture-at-bind reasoning as match_threshold above. UNRESTRICTED: tuning
    # a cost-estimation coefficient for one's own query is not a data-access
    # grant, same reasoning as match_threshold.
    "like_selectivity_decay": (
        FLOAT64, FromConfig("LIKE_SELECTIVITY_DECAY"), VariableOwner.USER, Visibility.UNRESTRICTED),
    # Bind-time only, read by visit_insert / visit_merge / visit_compaction_commit
    # into their sinks' parameters - same capture-at-bind reasoning as
    # match_threshold. UNRESTRICTED: tuning how your OWN write batches its output
    # files is not a data-access grant. The sink clamps this to rugo's DEFAULT_ROWS_PER_ROW_GROUP itself, so
    # a caller cannot SET this past the row-group ceiling.
    "write_coalesce_rows": (
        INT64, FromConfig("WRITE_COALESCE_ROWS"), VariableOwner.USER, Visibility.UNRESTRICTED),
    # Late-materialization tuning is per-QUERY: the right values depend on this
    # query's predicate selectivity, not on the deployment.
    "parquet_late_materialization_abandon_after": (
        INT64, FromConfig("PARQUET_LATE_MATERIALIZATION_ABANDON_AFTER"),
        VariableOwner.SERVER, Visibility.RESTRICTED),
    "parquet_late_materialization_max_selectivity": (
        FLOAT64, FromConfig("PARQUET_LATE_MATERIALIZATION_MAX_SELECTIVITY"),
        VariableOwner.SERVER, Visibility.RESTRICTED),
    "skene_late_materialization_max_selectivity": (
        FLOAT64, FromConfig("SKENE_LATE_MATERIALIZATION_MAX_SELECTIVITY"),
        VariableOwner.SERVER, Visibility.RESTRICTED),
    "skene_late_materialization_min_deferred_columns": (
        INT64, FromConfig("SKENE_LATE_MATERIALIZATION_MIN_DEFERRED_COLUMNS"),
        VariableOwner.SERVER, Visibility.RESTRICTED),

    # ── SERVER + RESTRICTED — worker counts. NOT settable. ─────────────────────
    # Architect ruling 2026-08-28: a worker count is a property of the ENGINE, not of
    # an individual execution. It describes the process — how wide this deployment
    # runs — so it cannot be a per-statement choice, and `SET` is refused.
    #
    # This REVERSES the note that stood here, which made these USER/RESTRICTED so a
    # `platform_admin` could sweep them per session without a redeploy, and which
    # asked not to move them to SERVER without being re-read. It has been re-read and
    # overruled: the sweep it was defending is a deployment exercise (env var, or the
    # config attribute, which is now live per session — see FromConfig above), and
    # dressing a process-wide property as a per-query knob is what let the value and
    # the engine drift apart in the first place.
    #
    # Scope is worker counts ONLY. The HTTP knobs, coalescing ratios and in-flight
    # limit below remain USER/RESTRICTED — they are per-request IO shaping, and the
    # ruling did not reach them.
    "parquet_gcs_io_workers": (INT64, FromConfig("PARQUET_GCS_IO_WORKERS"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "parquet_local_io_workers": (INT64, FromConfig("PARQUET_LOCAL_IO_WORKERS", via="resolve_parquet_local_io_workers"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "max_execution_workers": (INT64, FromConfig("MAX_EXECUTION_WORKERS", via="resolve_max_execution_workers"), VariableOwner.SERVER, Visibility.RESTRICTED),
    # How gs:// ranges are read (rest | grpc = DirectPath) and the DirectPath pool
    # size — process-wide by design (docs/GCS_DIRECTPATH_READS_DESIGN.md R4), so
    # SERVER: shown, not SET-able.
    "gcs_transport": (VARCHAR, FromConfig("GCS_TRANSPORT"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "gcs_grpc_connections": (INT64, FromConfig("GCS_GRPC_CONNECTIONS"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "io_budget_percent": (INT64, FromConfig("IO_BUDGET_PERCENT"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "http_max_requests_in_flight": (INT64, FromConfig("HTTP_MAX_REQUESTS_IN_FLIGHT"), VariableOwner.SERVER, Visibility.RESTRICTED),
    # Same reasoning as the three above, for the HTTP client that services GCS
    # range reads (src/cpp/http_client.cpp / rugo/src/parquet/io_pipeline.hpp).
    # Named for what they DO, not for the env var they replace — the old env-only
    # names (OPTERYX_HTTP_MAX_HOST_CONNECTIONS etc.) were too terse to be self-explanatory
    # on a `SHOW VARIABLES` a caller has never seen before.
    "http_max_connections_per_host": (
        INT64, FromConfig("HTTP_MAX_CONNECTIONS_PER_HOST"), VariableOwner.USER, Visibility.RESTRICTED),
    "http_max_retries": (
        INT64, FromConfig("HTTP_MAX_RETRIES"), VariableOwner.USER, Visibility.RESTRICTED),
    "http_stall_ms": (INT64, FromConfig("HTTP_STALL_MS"), VariableOwner.USER, Visibility.RESTRICTED),
    "http_ceiling_ms": (INT64, FromConfig("HTTP_CEILING_MS"), VariableOwner.USER, Visibility.RESTRICTED),
    "http_connect_ms": (INT64, FromConfig("HTTP_CONNECT_MS"), VariableOwner.USER, Visibility.RESTRICTED),
    # HTTP/2 multiplexing. Named for the state a caller does NOT want (per the
    # convention at the top of this file), so the default-False state is the fast
    # one. `disable_http_multiplexing` exists to A/B the CURLOPT_PIPEWAIT fix
    # against the old connection-per-range behaviour WITHOUT a redeploy — the
    # reason the coalescing ratios below are settable. `disable_http2` is a
    # diagnostic, not a performance knob: it pins HTTP/1.1 so the contribution of
    # h2 can be measured (a low connection cap should then become catastrophic
    # rather than faster). See HttpTuning in src/cpp/http_client.hpp.
    "disable_http_multiplexing": (
        BOOLEAN, FromConfig("DISABLE_HTTP_MULTIPLEXING"), VariableOwner.USER, Visibility.RESTRICTED),
    "http_pipewait": (
        BOOLEAN, FromConfig("HTTP_PIPEWAIT"), VariableOwner.USER, Visibility.RESTRICTED),
    "disable_http2": (
        BOOLEAN, FromConfig("DISABLE_HTTP2"), VariableOwner.USER, Visibility.RESTRICTED),
    # Splits submission depth from thread count — `parquet_gcs_io_workers` alone
    # moves both, so the sweep that found 16 optimal could not attribute the win
    # to concurrency vs pipelining depth. Also drives IO pool size.
    # ABSOLUTE (0 = auto = workers + 2), not a delta: expressing it as a delta
    # made the key test case (many threads, SHALLOW window) require a negative
    # value, which silently failed to apply on production.
    # Remote range coalescing — see PARQUET_IO_COALESCE_WASTE_RATIO in config.py.
    # SET-able because the right value is REGIME-dependent: a bandwidth-capped
    # link wants ~0 (never buy bytes to save a cheap round-trip), a high-RTT link
    # wants more (round-trips dominate, wasted bytes are cheap).
    "parquet_io_coalesce_waste_ratio": (
        FLOAT64, FromConfig("PARQUET_IO_COALESCE_WASTE_RATIO"), VariableOwner.USER, Visibility.RESTRICTED),
    "parquet_io_coalesce_max_bytes": (
        INT64, FromConfig("PARQUET_IO_COALESCE_MAX_BYTES"), VariableOwner.USER, Visibility.RESTRICTED),
    # Absolute gap below which runs always merge — see PARQUET_IO_COALESCE_GAP_BYTES.
    "parquet_io_coalesce_gap_bytes": (
        INT64, FromConfig("PARQUET_IO_COALESCE_GAP_BYTES"), VariableOwner.USER, Visibility.RESTRICTED),
    # Skene v3's own range coalescer (design R12) — same rule as parquet's, own
    # knobs; see SKENE_IO_COALESCE_* in config.py.
    "skene_io_coalesce_waste_ratio": (
        FLOAT64, FromConfig("SKENE_IO_COALESCE_WASTE_RATIO"), VariableOwner.USER, Visibility.RESTRICTED),
    "skene_io_coalesce_max_bytes": (
        INT64, FromConfig("SKENE_IO_COALESCE_MAX_BYTES"), VariableOwner.USER, Visibility.RESTRICTED),
    "parquet_io_in_flight_limit": (
        INT64, FromConfig("PARQUET_IO_IN_FLIGHT_LIMIT"), VariableOwner.USER, Visibility.RESTRICTED),
    # Remote fetch-ahead depth (0 = off): decouples requests in flight from the
    # decode thread count — see PARQUET_IO_FETCH_AHEAD in config.py for the
    # measurements and the two combinations the planner rejects as inert.
    "parquet_io_fetch_ahead": (
        INT64, FromConfig("PARQUET_IO_FETCH_AHEAD"), VariableOwner.USER, Visibility.RESTRICTED),
    # Minimum REMOTE fetch blocks (post-pruning) before the depth above is armed;
    # 0 = no minimum. SET-able SEPARATELY from the depth on purpose: the depth is
    # how wide to fetch, the gate is how big a scan has to be before that width
    # pays, and tuning either through the other is exactly the entanglement that
    # made the worker/window sweep unattributable. See
    # PARQUET_IO_FETCH_AHEAD_MIN_BLOCKS in config.py.
    "parquet_io_fetch_ahead_min_blocks": (
        INT64, FromConfig("PARQUET_IO_FETCH_AHEAD_MIN_BLOCKS"),
        VariableOwner.USER, Visibility.RESTRICTED),
    # C7: false = this statement's parquet scans may use chunk-cache hits but never
    # fill it, and the cache is flushed before it runs. For compaction-style jobs
    # that read every byte once (ruling: compaction flushes, never admits).
    "chunk_cache_admit": (BOOLEAN, True, VariableOwner.USER, Visibility.UNRESTRICTED),

    # ── SERVER (informational) — these DECLARE system behaviour to a client ─────
    # Not read by the engine, and that is not a reason to drop them: they are an
    # interface contract. A client asks "what character set will I get back?", "when
    # will you time me out?" — and the answer has to be published somewhere. Their
    # value is the ANSWER, so it must track real behaviour; a stale entry here is a
    # lie to every client that reads it.
    "character_set_client": (VARCHAR, "utf8", VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "system_time_zone": (VARCHAR, "UTC", VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "sql_mode": (VARCHAR, "opteryx", VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "default_storage_engine": (VARCHAR, "rugo-parquet", VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # Seconds. Mirrors jobs.opteryx's JOB_MAX_RUNTIME (timedelta(minutes=20)) — a job
    # still non-terminal past this is reported FAILED. Declared in ANOTHER REPO, so
    # nothing here can catch it drifting; re-check both if either moves.
    # NOTE: MySQL's variable of this name is MILLIseconds, so a MySQL-speaking client
    # reads 1200 as 1.2s rather than 20 minutes.
    "max_execution_time": (INT64, 1200, VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # Characters. Mirrors jobs.opteryx's submit guard, which rejects a longer
    # sql_text with HTTP 400 before the engine ever sees it. Same cross-repo
    # caveat as max_execution_time above.
    "max_sql_length": (INT64, 256_000, VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # INT32 max (2**30 - 1). NOT ENFORCED YET — this currently only DECLARES the
    # intended ceiling; nothing caps a result set at this value today. Wiring the
    # enforcement is deliberately separate work.
    "sql_select_limit": (INT64, 1073741824, VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # Days a job survives — the RECORD (status, telemetry, error) and its RESULTS
    # alike. One number, deliberately: there used to be a second variable,
    # `job_retention_days`, declaring that the record outlived its data (14 vs 7),
    # and the split meant three different answers in three different places. It was
    # removed rather than set to the same value as this one, which would only invite
    # the split to reopen. Mirrors jobs.opteryx's JOB_TTL_DAYS, which sets each job's
    # `purge_at` AND gates every route that serves results.
    "result_retention_days": (INT64, 10, VariableOwner.SERVER, Visibility.UNRESTRICTED),

    # ── SERVER — the environment variable sets these; not settable mid-query ────
    # There is no practical reason to disable the optimizer mid-query, so SERVER is
    # honest: env-set at startup, discoverable, not settable. As a USER variable this
    # was a `SET` that silently did nothing.
    #
    # The original note here justified SERVER partly on the read site binding
    # `config.DISABLE_OPTIMIZER` by value at import — that is no longer true. That
    # site (and `validate_optimizer_plans`, and both `max_consecutive_cache_failures`
    # sites in managers/kvstores) now reads the config attribute at CALL time, so the
    # row this table advertises and the value the code obeys cannot drift. The
    # SERVER ruling stands on its own merit above, NOT on the read site being frozen.
    # RESTRICTED because it is documented **DANGEROUS** (most queries fail with it on).
    "disable_optimizer": (BOOLEAN, FromConfig("DISABLE_OPTIMIZER"), VariableOwner.SERVER, Visibility.RESTRICTED),
    # Deployment shape: where the caches live, which project.
    "max_consecutive_cache_failures": (INT64, FromConfig("MAX_CONSECUTIVE_CACHE_FAILURES"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "local_store_root": (VARCHAR, FromConfig("LOCAL_STORE_ROOT"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "manifest_cache_path": (VARCHAR, FromConfig("MANIFEST_CACHE_PATH"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "manifest_cache_bytes": (INT64, FromConfig("MANIFEST_CACHE_BYTES"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "manifest_remote_location": (VARCHAR, FromConfig("MANIFEST_REMOTE_LOCATION"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "footer_remote_location": (VARCHAR, FromConfig("FOOTER_REMOTE_LOCATION"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "kvstore_location": (VARCHAR, FromConfig("KVSTORE_LOCATION"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "kvstore_key_prefix": (VARCHAR, FromConfig("KVSTORE_KEY_PREFIX"), VariableOwner.SERVER, Visibility.RESTRICTED),
    # Credentials-adjacent: names the cloud project this deployment reads from.
    "gcp_project_id": (VARCHAR, FromConfig("GCP_PROJECT_ID", or_else=""), VariableOwner.SERVER, Visibility.RESTRICTED),
    # Diagnostics — same class as `trace`, but process-wide rather than per-query,
    # so they are env-set rather than SET-able.
    "opteryx_debug": (BOOLEAN, FromConfig("OPTERYX_DEBUG"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "disable_gc_during_query": (BOOLEAN, FromConfig("OPTERYX_DISABLE_GC_DURING_QUERY"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "validate_optimizer_plans": (BOOLEAN, FromConfig("VALIDATE_OPTIMIZER_PLANS"), VariableOwner.SERVER, Visibility.RESTRICTED),

    # ── SERVER — host facts, detected once at import ────────────────────────────
    # No env var and no SET: these describe the machine the process landed on, so
    # SERVER ("fixed per instantiation") is the honest owner. RESTRICTED for the
    # same reason as `architecture` and `gcp_project_id` — they describe the
    # DEPLOYMENT, not the caller's query, and an ordinary caller learning the host's
    # RAM or interpreter build learns nothing about their own data.
    "python_version": (VARCHAR, _python_version(), VariableOwner.SERVER, Visibility.RESTRICTED),
    # The companion libraries a deployment installs beside the engine, read from
    # their installed metadata. The engine's own version is `version`/`build`; these
    # answer "which access/catalog/iceberg code is this process running", which
    # neither of those can. RESTRICTED alongside `python_version`: they describe the
    # DEPLOYMENT. None when the distribution is not installed.
    # Looked up when first READ, not here (see InstalledVersion).
    "opteryx_access_version": (VARCHAR, InstalledVersion("opteryx-access"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "opteryx_catalog_version": (VARCHAR, InstalledVersion("opteryx-catalog"), VariableOwner.SERVER, Visibility.RESTRICTED),
    "opteryx_iceberg_version": (VARCHAR, InstalledVersion("opteryx-iceberg"), VariableOwner.SERVER, Visibility.RESTRICTED),
    # `sys.platform` rather than the native is_linux/is_macos probes in
    # opteryx.compiled.platform: those answer two yes/no questions and collapse
    # everything else (BSD, Windows) to a silent "neither", which would report a
    # host we don't recognise as if we'd checked and found nothing.
    "operating_system": (VARCHAR, sys.platform, VariableOwner.SERVER, Visibility.RESTRICTED),
    # BYTES, named so — matches manifest_cache_bytes. Total physical RAM as the
    # kernel reports it; on a container this is the HOST's RAM, not the cgroup
    # limit, so it is not a memory budget and must not be read as one. `or None`:
    # a real host is never 0 bytes of RAM, so a 0 from the detector means the
    # probe failed (e.g. gVisor sandboxes like Cloud Run's default execution
    # environment don't reliably expose /proc/meminfo or sysinfo(2)). Reporting
    # that failure as 0 would be a false answer; None is the honest "don't know".
    "physical_memory_bytes": (INT64, physical_memory_total_bytes() or None, VariableOwner.SERVER, Visibility.RESTRICTED),
    # The CONTAINER's ceiling, as opposed to `physical_memory_bytes` (the HOST's
    # RAM) — this is the actual memory budget on a cgroup-constrained deployment
    # like Cloud Run. None means no cgroup limit is in effect (bare metal, macOS)
    # or it could not be detected; never conflated with a literal 0-byte limit.
    "memory_limit_bytes": (INT64, cgroup_memory_limit_bytes() or None, VariableOwner.SERVER, Visibility.RESTRICTED),
    # LOGICAL CPUs (hardware threads), not physical cores — the same number
    # std::thread::hardware_concurrency reports. Same container caveat as the RAM
    # above: this is the host's count, not the cgroup's CPU quota, so it is not
    # the parallelism budget. `max_execution_workers` is that.
    "cpu_count": (INT64, _cpu_count(), VariableOwner.SERVER, Visibility.RESTRICTED),
    # Cache topology of one core, so a working set can be sized against the cache it
    # actually has to fit in. `cpu_l2_cache_bytes` is NOT per core on its own: read it
    # with `cpu_l2_shared_cpus` — 1 means private to the core, more means a cluster or
    # socket cache shared by that many logical CPUs (Apple's L2 is per performance
    # cluster, not per core). None where the probe cannot read the figure (a sandbox
    # that hides sysfs), never a fabricated 0. RESTRICTED like the host facts above:
    # this describes the deployment.
    "cpu_l1d_cache_bytes": (INT64, _l1d_cache_bytes() or None, VariableOwner.SERVER, Visibility.RESTRICTED),
    "cpu_l1i_cache_bytes": (INT64, _l1i_cache_bytes() or None, VariableOwner.SERVER, Visibility.RESTRICTED),
    "cpu_l2_cache_bytes": (INT64, _l2_cache_bytes() or None, VariableOwner.SERVER, Visibility.RESTRICTED),
    "cpu_l2_shared_cpus": (INT64, _l2_shared_cpus() or None, VariableOwner.SERVER, Visibility.RESTRICTED),
    # The buffering ("holistic") aggregates' memory ceilings. These are here to be
    # COMMUNICATED, not changed: MEDIAN/PERCENTILE_CONT and ARRAY_AGG retain every input value
    # until finalize, and each fails loud on its own global byte budget. Without a
    # row here, an author who hits that failure has no way to learn where the line
    # was, and no way to see it BEFORE hitting it — which is what this table exists
    # to prevent (see the module docstring).
    #
    # UNRESTRICTED, unlike the host facts above: this is a limit on the CALLER'S OWN
    # QUERY, so it is exactly the kind of thing an ordinary user needs to see.
    # SERVER-owned, so nobody can `SET` it — the budget is a compile-time constant
    # in the native sinks, and a session that appeared to change it would be lying.
    #
    # Deliberately NOT seeded from `config`, breaking this table's usual pattern:
    # config defaults are default-or-env, and reading these from config would imply
    # an environment override that does not exist. They come from the native
    # constants themselves (engine/agg_budgets.hpp) so the reported figure and the
    # enforced figure cannot drift apart.
    #
    # These REPLACE `array_agg_max_values_per_group`, which reported a per-group
    # ELEMENT cap that no longer exists (it bounded nothing — the group count is
    # unbounded — while refusing ordinary group sizes).
    "median_memory_budget_bytes": (INT64, _median_budget_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # Cross-query decompressed chunk cache (C7, docs/C7_PAGE_CACHE_DESIGN.md): the
    # configured share of the container and the reserve held back from it, and the
    # budget they produce (0 = off: under 2 GiB). Process-wide, set at import.
    "chunk_cache_memory_percent": (
        INT64, FromConfig("CHUNK_CACHE_MEMORY_PERCENT"), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "chunk_cache_reserve_bytes": (
        INT64, FromConfig("CHUNK_CACHE_RESERVE_BYTES"), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "chunk_cache_budget_bytes": (
        INT64, _chunk_cache_budget_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # Slab pool (draken/core/slab_pool.h): bytes of free 2 MiB slots kept faulted
    # between queries, and bytes faulted at import. Read back from the pool itself
    # (not config) so the row shows what the process is doing. Process-wide.
    "slab_pool_budget_bytes": (
        INT64, _slab_pool_budget_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "slab_pool_prefault_bytes": (
        INT64, _slab_pool_prefault_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # Morsel spill (engine/spill_budgets.hpp, docs/MORSEL_SPILL_DESIGN.md): the
    # flush trigger and the backpressure ceiling for buffered accumulation.
    # Enforced only when a spill root is configured (KVSTORE_LOCATION);
    # unconfigured, buffered accumulation is unbounded, exactly the pre-spill
    # engine. A threshold nobody can discover makes a spilling query a mystery
    # slowdown instead of an explained one.
    "spill_flush_bytes": (INT64, _spill_flush_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "spill_ceiling_bytes": (INT64, _spill_ceiling_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "array_agg_memory_budget_bytes": (INT64, _array_agg_budget_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    # CIDR_AGG reports TWO, because it has two independent ceilings and telling an
    # author only one of them would misdescribe which limit they hit. The state
    # budget bounds the address sets, which dedup and so grow with DISTINCT
    # addresses; the emit budget bounds the CIDR text, whose size does not follow
    # from the state's at all — the worst-case output is 2^31 blocks from a state
    # sitting at exactly the state ceiling.
    "cidr_agg_state_budget_bytes": (INT64, _cidr_agg_state_budget_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
    "cidr_agg_emit_budget_bytes": (INT64, _cidr_agg_emit_budget_bytes(), VariableOwner.SERVER, Visibility.UNRESTRICTED),
}
# fmt: on


# The config-backed entries, resolved once here so the per-session container does
# not re-scan the whole table. Reading every named constant NOW also fails the
# import outright if a `FromConfig` names a constant `opteryx.config` does not
# define — a typo must not degrade into a variable that silently reports `None`.
_CONFIG_BACKED_KEYS: Tuple[str, ...] = tuple(
    key
    for key, entry in SYSTEM_VARIABLES_DEFAULTS.items()
    if isinstance(entry[1], FromConfig)
)
_MISSING = object()
_resolver = None
for _key in _CONFIG_BACKED_KEYS:
    _source = SYSTEM_VARIABLES_DEFAULTS[_key][1]
    if getattr(config, _source.name, _MISSING) is _MISSING:
        raise RuntimeError(
            f"System variable {_key!r} is declared FromConfig({_source.name!r}), "
            f"but opteryx.config defines no such constant."
        )
    # `via` gets the same treatment for the same reason: a typo'd resolver name must
    # fail the import, not degrade into a TypeError on the first session built.
    if _source.via is not None:
        _resolver = getattr(config, _source.via, _MISSING)
        if _resolver is _MISSING or not callable(_resolver):
            raise RuntimeError(
                f"System variable {_key!r} is declared FromConfig(..., via={_source.via!r}), "
                f"but opteryx.config defines no such callable."
            )
del _key, _source, _resolver


class SystemVariablesContainer:
    def __init__(self, owner: VariableOwner = VariableOwner.USER):
        # `.copy()` is a C-speed shallow copy of the whole table; only the
        # config-backed entries are then re-read. That keeps the per-session cost
        # at one dict copy plus ~36 getattrs, rather than rebuilding every entry.
        variables = SYSTEM_VARIABLES_DEFAULTS.copy()
        for key in _CONFIG_BACKED_KEYS:
            variable_type, source, variable_owner, visibility = variables[key]
            variables[key] = (variable_type, source.read(), variable_owner, visibility)
        self._variables = variables
        self._owner = owner

    def _entry(self, key: str) -> VariableSchema:
        """The stored entry for `key`, with a deferred default resolved in place.

        Every read path goes through here, so no reader ever sees an
        `InstalledVersion` placeholder. Callers check membership first.
        """
        entry = self._variables[key]
        if isinstance(entry[1], InstalledVersion):
            entry = (entry[0], entry[1].read(), entry[2], entry[3])
            self._variables[key] = entry
        return entry

    def __getitem__(self, key: str) -> Any:
        if key not in self._variables:
            raise VariableNotFoundError(key)
        return self._entry(key)[1]

    def __setitem__(self, key: str, value: Any) -> None:
        # `SET @@name` names the system variable `name`, as `as_column` reads it.
        # Without this the `@` test below stored it as a USER variable called
        # `@@name` — the system variable untouched and its permission check skipped.
        if key.startswith("@@"):
            key = key[2:]
        if key[0] == "@":
            variable_type = value.type
            owner = VariableOwner.USER
            visibility = Visibility.UNRESTRICTED
        else:
            if key not in self._variables:
                from opteryx.utils import suggest_alternative

                suggestion = suggest_alternative(key, list(self._variables.keys()))

                raise VariableNotFoundError(variable=key, suggestion=suggestion)
            self.check_settable(key, value.type)
            variable_type, _, owner, visibility = self._variables[key]

        self._variables[key] = (variable_type, value.value, owner, visibility)

    def check_settable(self, key: str, value_type) -> None:
        """Owner / visibility / type gate for a write to `key`.

        Extracted from `__setitem__` so that per-scan overrides — a table hint
        naming one of these variables — run the IDENTICAL check. A hint is
        inline SQL text; if it had its own gate, or none, it would be a way
        around the permissions SET enforces.

        Raises `VariableNotFoundError` for an unknown name (with a spelling
        suggestion), `PermissionsError` for owner rank or a missing
        `platform_admin` entitlement, and `ValueError` on a type mismatch.
        """
        if key not in self._variables:
            from opteryx.utils import suggest_alternative

            raise VariableNotFoundError(
                variable=key,
                suggestion=suggest_alternative(key, list(self._variables.keys())),
            )
        variable_type, _, owner, visibility = self._variables[key]
        if owner > self._owner:
            raise PermissionsError(
                f"This session is not permitted to set the variable {md_column(key)}."
            )
        # A RESTRICTED variable requires `platform_admin` to WRITE, independent of
        # (and in addition to) the owner-rank check above. This is deliberately
        # separate from Visibility's read-side gate in variables_data.py: a
        # RESTRICTED-but-USER-owned variable (e.g. `disable_optimizer`) would
        # otherwise be settable by any caller purely by owner rank, with no
        # entitlement check at all — visibility said "don't list it for
        # non-admins" but said nothing about writes. `trace` is UNRESTRICTED
        # specifically so it is NOT caught by this — see its comment above.
        if visibility == Visibility.RESTRICTED and not self._caller_is_platform_admin():
            raise PermissionsError(
                f"Setting {md_column(key)} requires the "
                f"{md_code(PLATFORM_ADMIN_ENTITLEMENT)} entitlement, which this "
                f"session does not hold."
            )
        if variable_type != value_type:
            raise ValueError(
                f"The variable {md_column(key)} holds "
                f"{md_code(variable_type)} values, so {md_code(value_type)} "
                f"cannot be assigned to it."
            )

    def _caller_is_platform_admin(self) -> bool:
        """Whether this container's caller holds `platform_admin`.

        Fails closed: a container with no `user_entitlements` entry (or a value
        that doesn't behave like an iterable of names) reads as "not an admin",
        never as "unknown, so allow it".
        """
        if "user_entitlements" not in self._variables:
            return False
        held = self._variables["user_entitlements"][1]
        if callable(getattr(held, "to_pylist", None)):
            held = held.to_pylist()
        if not isinstance(held, (list, tuple, set, frozenset)):
            return False
        return PLATFORM_ADMIN_ENTITLEMENT in held

    def details(self, key: str) -> VariableSchema:
        if key not in self._variables:
            raise VariableNotFoundError(key)
        return self._entry(key)

    def __contains__(self, key: str) -> bool:
        return key in self._variables

    def __iter__(self):
        return iter(self._variables)

    def __len__(self):
        return len(self._variables)

    def snapshot(self, owner: VariableOwner = VariableOwner.USER) -> "SystemVariablesContainer":
        return SystemVariablesContainer(owner)

    def as_column(self, key: str, *, plan_context, aliases=None):
        """Return a variable as a CONSTANT column.

        This is the `SELECT @@name` read path (binder.create_variable_node), and it
        is the SECOND surface RESTRICTED has to hold: `SHOW VARIABLES` omitting the
        row is worthless if the value is still one `@@name` away. Ad-hoc `@x` user
        variables never reach the check — they are registered UNRESTRICTED by
        __setitem__ and belong to the caller who set them.

        The column is minted in the query's column table (`plan_context`), with
        `aliases` (the `AS` name it is read under) - a row is fixed once minted.
        """
        # system variables aren't stored with the @@
        #
        # Both branches LOOK the name up rather than subscripting it: the `@@` branch
        # used to index directly, so an unknown system variable escaped as a bare
        # `KeyError('version')` — untyped, and naming the stripped key rather than
        # what the user wrote — while the `@x` branch next to it raised
        # VariableNotFoundError. One read path, one error.
        #
        # No "did you mean" suggestion here, unlike the SET path. Suggestions are an
        # existence oracle, and this container holds RESTRICTED variables whose whole
        # point is that a non-admin cannot learn whether they exist (see the
        # PermissionsError below). A typo'd `@@local_store_rot` must not be answered
        # with the name of a variable the caller is not allowed to read.
        name = key[2:] if key.startswith("@@") else key
        variable = self._variables.get(name)
        if not variable:
            raise VariableNotFoundError(key)
        if variable[3] == Visibility.RESTRICTED and not self._caller_is_platform_admin():
            # Deliberately NOT VariableNotFoundError: this variable does exist, and
            # reporting it as missing would be a lie that also hands out a
            # does-it-exist oracle via the "did you mean" suggestions.
            raise PermissionsError(
                f"Reading {md_column(key)} requires the "
                f"{md_code(PLATFORM_ADMIN_ENTITLEMENT)} entitlement, which this session "
                f"does not hold."
            )
        # Resolved only AFTER the visibility check: a caller refused the read does
        # not get to trigger the lookup either.
        variable = self._entry(name)
        return plan_context.columns.constant(
            key, column_type=variable[0], value=variable[1], aliases=aliases
        )


# load the base set
SystemVariables = SystemVariablesContainer(VariableOwner.INTERNAL)


def resolve(name: str, variables, default=None):
    """Resolve a tunable through the full chain: code default -> env -> SET.

    THE single resolution point. Call this from a read site instead of reading
    `config.X` directly, so that the value a `SHOW VARIABLES` row advertises and the
    value the engine actually uses cannot drift apart — if they can drift,
    `SHOW VARIABLES` lies.

    The first two layers are already collapsed by the time we get here: the defaults
    table is seeded from `opteryx.config`, whose `get()` is default-or-env. So the
    session container IS the resolved value, and this reads it.

    Parameters:
        name: the variable name as registered in SYSTEM_VARIABLES_DEFAULTS.
        variables: the session's SystemVariablesContainer (typically
            `self.properties.variables` inside an operator). A caller with no
            session (EXPLAIN-only paths, direct-construction tests) may pass
            None/{} and gets `default`.
        default: value when this session carries no such variable. Passing the
            `config.X` constant keeps a read site working for callers that have no
            session at all.
    """
    if not variables or name not in variables:
        return default
    return variables[name]
