# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
JSONL Read Node

SQL Query Execution Plan Node for `READ_JSONL(path)` and manifest-backed scans of
JSONL datasets.

This node is PLANNING ONLY. Execution is the native streaming Source
(src/cpp/engine/native_jsonl_scan_source.hpp, compiled by
opteryx.managers.execution.compiler._Compiler._compile_jsonl_scan): its own decode
pool cuts every file into newline-aligned chunks and decodes them through rugo's C++
JSONL path while execution consumes them. There is no Python read path —
`read_morsels` raises.

What this node fixes at plan time:
- `jsonl_files`: resolved at bind time (opteryx.planner.binder.dataset) from a glob
  or an exact path — length 1 for a non-glob path.
- `jsonl_physical_columns` / `jsonl_predicates`: the optimizer's projection and
  predicate pushdown, as physical (pre-alias) names and rugo (column, op, value)
  tuples. One physical column can feed several identities.
- `pinned_schema()`: the bind-time schema pinned onto every chunk, so a later
  chunk is parsed strictly as the bound types and a value that does not fit fails
  loud. A bound column whose key appears in NO record of a chunk is column drift
  and fails loud naming the file — except a nested `key->>'sub'` column, which a
  chunk may legitimately lack.
- `native_scan_locations()`: where each file is read from. Local paths are mapped;
  remote ones are fetched whole, with no credential unless the statement names a
  stored secret (`credentials =>`).
"""

from opteryx.compiled.http_client import RequestAuth
from opteryx.connectors.io_systems.native_locations import function_scan_locations
from opteryx.exceptions import NotSupportedError
from opteryx.models import QueryProperties

# BasePlanNode/ReaderNode/Morsel in scope via _operators.pyx include.


cdef class JsonlReadNode(ReaderNode):
    """Read node for READ_JSONL(path), backed by rugo's JSONL decoder."""

    # Stage 4: resolved, sorted, non-empty list of files this scan reads --
    # length 1 for a plain (non-glob) path. See opteryx.planner.binder.dataset.
    cdef public list jsonl_files
    cdef public list jsonl_physical_columns  # pushed-down projection, pre-alias physical names
    # Pushed-down predicates as rugo (physical_column_name, op, value) tuples --
    # see opteryx.planner.physical_planner._translate_jsonl_predicates.
    cdef public list jsonl_predicates
    # Resolved READ_JSONL(... key => value) options (Stage 3), forwarded
    # unchanged to rugo on every chunk's decode; see opteryx.planner.binder.dataset.
    cdef public bint jsonl_fail_on_error
    cdef public long long jsonl_infer_sample_size
    # READ_JSONL(..., as_variant => name): the one column, holding each whole record.
    cdef public str jsonl_whole_record

    def __init__(
        self,
        properties: QueryProperties,
        step,
        list jsonl_files,
        list jsonl_physical_columns,
        list jsonl_predicates,
    ) -> None:
        """A READ_JSONL FunctionDataset step, or a manifest-backed Scan of a JSONL
        dataset. The file list, the pushed-down projection (pre-alias physical
        names) and the predicates as rugo tuples are the physical planner's
        translation of either. Only READ_JSONL carries decode options."""
        ReaderNode.__init__(self, properties, step)
        self.jsonl_files = jsonl_files
        self.jsonl_physical_columns = jsonl_physical_columns
        self.jsonl_predicates = jsonl_predicates
        self.jsonl_fail_on_error = True
        self.jsonl_infer_sample_size = 5
        self.jsonl_whole_record = None
        if step.node_type in steps_with("jsonl_fail_on_error"):
            if step.jsonl_fail_on_error is not None:
                self.jsonl_fail_on_error = step.jsonl_fail_on_error
            if step.jsonl_infer_sample_size is not None:
                self.jsonl_infer_sample_size = step.jsonl_infer_sample_size
            self.jsonl_whole_record = step.jsonl_whole_record

    @property
    def name(self) -> str:  # pragma: no cover
        return "JSONL Reader"

    def native_scan_locations(self) -> tuple:
        """(urls, auth) for the native Source: "" for a local path (memory-mapped) or the
        URL to GET each of `jsonl_files` from, and the credential to GET it with. Raises
        NotSupportedError for anything else, before any byte is read.

        SECURITY: READ_JSONL is a bare dataset function - any SQL text can name any path -
        so `function_scan_locations` never reads one with this process's credentials. A
        connector-backed (catalog) scan reads through the connector's filesystem, which may
        hold platform credentials, so its remote files are refused rather than fetched
        anonymously or with those credentials."""
        credentialed = getattr(self.connector, "credentialed_filesystem", None)
        if credentialed is None and getattr(self.connector, "filesystem", None) is not None:
            for path in self.jsonl_files:
                if "://" in path:
                    raise NotSupportedError(
                        f"JSONL dataset file '{path}' is remote; JSONL datasets are "
                        "read from local files only — authenticated remote JSONL reads "
                        "are not supported."
                    )
            return ["" for _ in self.jsonl_files], RequestAuth()
        return function_scan_locations("READ_JSONL", self.dataset, self.jsonl_files, credentialed)

    def pinned_schema(self) -> dict:
        """The bind-time schema pinned onto every chunk, ``{physical_name:
        str(ColumnType)}`` -- the platform's own type spelling, which rugo's
        declared-type vocabulary reads verbatim. Computed from the (physical name,
        expected column) pairs, so a physical column feeding several identities is
        declared once. Predicate-only columns are not typed here: rugo evaluates a
        pushed predicate on the raw token during the map build."""
        return {
            physical_name: str(expected.schema_column.column_type)
            for physical_name, expected in zip(self.jsonl_physical_columns, self.columns or [])
        }

    def read_morsels(self):
        from opteryx.exceptions import InvalidInternalStateError

        raise InvalidInternalStateError(
            "JsonlReadNode executes only as a native engine source "
            "(NativeJsonlScanSource); it has no Python read path."
        )
