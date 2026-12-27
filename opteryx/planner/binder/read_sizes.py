# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""The logical bytes a READ_* function's files hold, as the binder can know them.

These are what the `data_processed` meter bills a READ_* on (its docstring states the
rules). They are measured here because only the binder has the files open.
"""

from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple

from opteryx.compiled.structures.column_stats import fixed_itemsize
from opteryx.connectors.jsonl_io import first_schema_chunk


def extension(path: str) -> str:
    return path.rsplit("/", 1)[-1].rpartition(".")[2].lower()


def text_file_bytes(
    filesystem,
    files: List[str],
    sizes: Dict[str, int],
    samples: Dict[str, Tuple[int, int]],
) -> int:
    """The uncompressed size of every file, whole.

    `sizes` is what the listing said (a path named exactly was not listed, so has none).
    `samples` is {extension: (bytes read, bytes they decompressed to)} from the files the
    binder already opened. A file's size is scaled by its extension's sample, which makes a
    plain file, and a compressed one no longer than the sample, exact and the rest estimates.
    A file is opened here only when its size or its extension's sample is not known."""
    total = 0
    for path in files:
        size = sizes.get(path)
        if size == 0:
            continue
        sample = samples.get(extension(path))
        if size is None or sample is None:
            file_obj = filesystem.open_input_file(path)
            try:
                size = len(file_obj.memoryview)
                if sample is None:
                    _, bytes_in, bytes_out = first_schema_chunk(file_obj.memoryview, path)
                    if bytes_out == 0:
                        continue
                    sample = samples[extension(path)] = (bytes_in, bytes_out)
            finally:
                file_obj.close()
        bytes_in, bytes_out = sample
        total += size * bytes_out // bytes_in
    return total


def unsized(columns) -> List[str]:
    """The (name, ColumnType or None) columns whose values have no fixed width."""
    return [name for name, ct in columns if ct is not None and not fixed_itemsize(ct.physical.value)]


def column_bytes(
    columns, rows: int, stated: Dict[str, Optional[int]], measured: int = 1, whole: int = 1
) -> Dict[str, int]:
    """{column name: dense bytes} over `rows` rows: the fixed width times the rows, else the size
    the file states, or a sample of it gives. A column with neither is left out, never given an invented width.

    `measured` and `whole` are the sizes of the files `rows` and `stated` came from and of all
    the files: the figures are scaled up by the two."""
    out = {}
    for column in columns:
        if column.column_type is None:
            continue
        size = fixed_itemsize(column.column_type.physical.value) * rows or stated.get(column.name)
        if size:
            out[column.name] = size * whole // measured
    return out
