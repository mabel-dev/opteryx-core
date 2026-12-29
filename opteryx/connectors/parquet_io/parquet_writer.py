# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Parquet writer for opteryx-managed relations.

Uses the native rugo writer (rugo.parquet_writer) — NO pyarrow. Morsels are
serialized straight to well-formed, PyArrow-readable parquet bytes.
"""

import os
from typing import Dict
from typing import Optional

from draken.morsels.morsel import Morsel
from opteryx import config
from opteryx.utils import unique_id

# The footer key rugo stamps when a file was written with the per-column layout
# (its narrow_chunk_bytes), read back by compaction to find files written before
# the layout, or under another threshold.
NARROW_CHUNK_BYTES_KEY = "rugo.narrow_chunk_bytes"


def narrow_write_options() -> dict:
    """The per-column layout options every engine-written data file takes:
    nothing when PARQUET_WRITE_NARROW_CHUNK_BYTES is 0 (the default — the
    grouped layout, byte for byte), else the threshold and the held-bytes
    budget. One place, so the local store and the catalog write the same
    layout from the same knobs."""
    if config.PARQUET_WRITE_NARROW_CHUNK_BYTES <= 0:
        return {}
    return {
        "narrow_chunk_bytes": config.PARQUET_WRITE_NARROW_CHUNK_BYTES,
        "narrow_held_budget_bytes": config.PARQUET_WRITE_NARROW_HELD_BUDGET_BYTES,
    }


def layout_is_current(footer_key_values: dict) -> bool:
    """Whether a file's footer says it was written with the layout the knob asks
    for now. Always True with the layout off: a knob at 0 never makes a file
    stale, whatever it was written with."""
    wanted = config.PARQUET_WRITE_NARROW_CHUNK_BYTES
    if wanted <= 0:
        return True
    return footer_key_values.get(NARROW_CHUNK_BYTES_KEY) == str(wanted)


def storage_profile_is_current(footer_key_values: dict) -> bool:
    """Whether a file's footer says it was written under rugo's "storage" profile, at
    the policy version this engine writes or a NEWER one: engines on two releases would
    otherwise rewrite each other's files forever."""
    from rugo.parquet import STORAGE_PROFILE_VERSION
    from rugo.parquet import WRITE_PROFILE_KEY

    profile, _, version = footer_key_values.get(WRITE_PROFILE_KEY, "").partition(":")
    return profile == "storage" and version.isdigit() and int(version) >= STORAGE_PROFILE_VERSION


class LocalDataFileWriter:
    """One parquet file in `relation_dir`, written a row group at a time.

    Streams through rugo's constant-memory writer into a `.tmp` file that is
    renamed into place on `close`, so a reader never sees a partial file.
    `abort` removes the temporary file; nothing is left behind.

    Every row group is folded into the file's native statistics (`FileStats`:
    per column the ordinal min / max and the null count - the dialect ANALYZE
    records), and `close` hands the file back as a native file row.
    """

    def __init__(self, relation_dir: str, sorted_by: Optional[str], sorted_descending: bool,
                 write_profile: str, key_value_metadata: Optional[Dict[str, str]] = None):
        from rugo.parquet import open_parquet_writer

        # lazy: the native manifest module must not be the first thing to load
        # opteryx.compiled.planner.column_type (it imports opteryx.types, which
        # imports it back)
        from opteryx.compiled.planner.native_manifest import FileStats

        self.file_name = f"data-{unique_id()}.parquet"
        self._full_path = os.path.join(relation_dir, self.file_name)
        self._tmp_path = f"{self._full_path}.tmp"
        # Held open across row groups; closed by close() or abort(), not a `with`.
        self._fh = open(self._tmp_path, "wb")  # noqa: SIM115
        self._writer = open_parquet_writer(
            self._fh.write,
            compression="zstd",
            sorted_by=sorted_by,
            sorted_descending=sorted_descending,
            profile=write_profile,
            key_value_metadata=key_value_metadata,
            **narrow_write_options(),
        )
        self._rows = 0
        self._bytes = 0
        self._row_groups = 0
        self._stats = FileStats()
        self._done = False

    @property
    def file_path(self) -> str:
        return self.file_name

    @property
    def record_count(self) -> int:
        return self._rows

    @property
    def uncompressed_size_in_bytes(self) -> int:
        return self._bytes

    def write_row_group(self, morsel: Morsel) -> None:
        if self._done:
            raise ValueError(f"write_row_group on a finished writer for '{self.file_name}'")
        if len(morsel) == 0:
            raise ValueError("cannot write an empty row group")
        self._writer.write_row_group(morsel)
        self._rows += len(morsel)
        self._bytes += morsel.nbytes
        self._row_groups += 1
        self._stats.add_row_group(morsel)

    def close(self):
        """Finish the file; it becomes visible under its name. Returns the
        file as a native file row (a one-file NativeManifest)."""
        if self._done:
            raise ValueError(f"close on a finished writer for '{self.file_name}'")
        if self._row_groups == 0:
            raise ValueError(f"close on '{self.file_name}' with no row groups written; abort it instead")
        self._done = True
        self._writer.close()
        self._fh.close()
        try:
            os.replace(self._tmp_path, self._full_path)
        except FileNotFoundError as exc:
            # The store removed the temporary while this file was still being written:
            # an OPTIMIZE's vacuum removes every file no snapshot references, and this
            # one is referenced by nothing until its commit lands.
            raise FileNotFoundError(
                f"'{self.file_name}' was removed before it could be finished; a "
                "concurrent OPTIMIZE removes files no snapshot references, and the "
                "write must be retried"
            ) from exc
        return self._stats.file_row(
            self.file_name,
            "PARQUET",
            self._rows,
            os.path.getsize(self._full_path),
            self._row_groups,
            self._bytes,
        )

    def abort(self) -> None:
        if self._done:
            return
        self._done = True
        self._writer = None
        self._fh.close()
        if os.path.exists(self._tmp_path):
            os.remove(self._tmp_path)


def open_data_file_writer(
    relation_dir: str,
    sorted_by: Optional[str] = None,
    sorted_descending: bool = False,
    write_profile: str = "fast",
    key_value_metadata: Optional[Dict[str, str]] = None,
) -> LocalDataFileWriter:
    """Open a streaming parquet file in `relation_dir` (must already exist).

    See Writable.open_data_file_writer for the handle's contract."""
    return LocalDataFileWriter(
        relation_dir, sorted_by, sorted_descending, write_profile, key_value_metadata
    )
