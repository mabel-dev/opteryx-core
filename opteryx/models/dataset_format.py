# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Dataset format identity — the single place file formats are recognised and
dispatched for catalog/filesystem Scans.

A dataset is SINGLE-FORMAT by decree: format is a property of the dataset, not
of individual files, and a dataset whose data files disagree is a hard error at
discovery — never a silent drop of the minority files, never a pick-a-winner.

A manifest's file rows carry these strings as their format. The physical
planner dispatches Scan nodes on the manifest's format through SCAN_READERS —
adding a reader for a new format means a producer stamp, a suffix here, and a
registry-name entry here; nothing else grows an if/elif chain.
"""

from typing import Iterable
from typing import Optional

from opteryx.exceptions import DataError

PARQUET = "PARQUET"
JSONL = "JSONL"
SKENE = "SKENE"
AVRO = "AVRO"
ORC = "ORC"
# A folder of .vortex files (docs/VORTEX_FORMAT_PROPOSAL.md).
VORTEX = "VORTEX"

# Recognised DATA file suffixes. Anything not listed here is not a data file
# (manifests, sidecars, readmes) and takes no part in format discovery.
#
# Compressed JSONL is JSONL: the reader decompresses gzip / zstd / lz4 by magic
# bytes. bzip2 / xz are listed too, NOT because they are readable but so a dataset
# holding them fails loud at the read (naming the file and codec) instead of
# having those files silently dropped from discovery as non-data.
SUFFIX_TO_FORMAT = {
    ".parquet": PARQUET,
    ".jsonl": JSONL,
    ".jsonl.gz": JSONL,
    ".jsonl.zst": JSONL,
    ".jsonl.zstd": JSONL,
    ".jsonl.lz4": JSONL,
    ".jsonl.bz2": JSONL,
    ".jsonl.xz": JSONL,
    ".skene": SKENE,
    ".avro": AVRO,
    ".orc": ORC,
    ".vortex": VORTEX,
}

# Format → operator-registry reader name for catalog/filesystem Scans.
# A format absent here is readable as a manifest but has no Scan operator yet.
SCAN_READERS = {
    PARQUET: "Parquet Reader",
    JSONL: "JSONL Reader",
    SKENE: "Skene Reader",
    AVRO: "Avro Reader",
    ORC: "ORC Reader",
    VORTEX: "Vortex Reader",
}


class MixedFormatDatasetError(DataError):
    """A dataset's data files carry more than one format.

    Datasets are single-format; a mixed listing means the dataset is
    malformed, and silently dropping the minority format would misreport
    the data. Fix the dataset, not the query.
    """


def format_for_path(path: str) -> Optional[str]:
    """The format a file path's suffix declares, or None for a non-data file."""
    lowered = path.lower()
    for suffix, file_format in SUFFIX_TO_FORMAT.items():
        if lowered.endswith(suffix):
            return file_format
    return None


def dataset_format(paths: Iterable[str], dataset: str = "") -> Optional[str]:
    """Discover a dataset's format from its data-file suffixes.

    Non-data suffixes are ignored; the data files present must agree.
    Returns None for a listing with no data files (an empty relation).
    Raises MixedFormatDatasetError when they disagree.
    """
    return single_format((format_for_path(path) for path in paths), dataset)


def single_format(formats: Iterable[Optional[str]], dataset: str = "") -> Optional[str]:
    """The one format a dataset's per-file formats (`format_for_path`'s answers,
    None for a non-data file) agree on — `dataset_format` for a caller that has
    already classified each path. None when there is no data file; raises
    MixedFormatDatasetError when they disagree."""
    found: Optional[str] = None
    for file_format in formats:
        if file_format is None:
            continue
        if found is None:
            found = file_format
        elif file_format != found:
            raise MixedFormatDatasetError(
                f"Dataset {dataset or '(unnamed)'} mixes {found} and {file_format} "
                "data files. Datasets are single-format; separate the formats into "
                "distinct datasets."
            )
    return found


def manifest_format(manifest, dataset: str = "") -> Optional[str]:
    """The single format a manifest's entries carry.

    Returns None for an empty manifest (an empty relation — any reader yields
    nothing). Raises MixedFormatDatasetError when entries disagree: a mixed
    manifest describes a malformed dataset.
    """
    if manifest is None:
        return None
    formats = manifest.file_formats()
    if not formats:
        return None
    found = formats[0]
    for file_format in formats[1:]:
        if file_format != found:
            raise MixedFormatDatasetError(
                f"Dataset {dataset or '(unnamed)'} manifest mixes {found} and "
                f"{file_format} files. Datasets are single-format."
            )
    return found
