import enum
import os
import sys

import pytest

os.environ.pop("OPTERYX_DEBUG", None)

sys.path.insert(1, os.path.join(sys.path[0], "../../../.."))

from typing import Optional

import opteryx
from opteryx.utils.formatter import format_sql


class Dataset(enum.Enum):
    TINY = "testdata.clickbench_tiny"
    MID = "scratch.hits_mid"
    FULL_SPLIT = "scratch.hits"
    FULL_SPLIT_RUGO_262K = "scratch.hits_rugo_262k" # preferred
    FULL_SINGLE = "scratch.hits_single"
    FULL_SPLIT_SKENE = "scratch.hits_skene"
    # Upstream's hits.json.gz split into 1M-row zstd shards (dev/clickbench/split_hits_json.sh).
    FULL_SPLIT_JSON = "scratch.hits_json"
    # FULL_SPLIT_RUGO_262K converted to 1M-row Avro shards
    # (dev/clickbench/parquet_to_avro.py). Avro is not a stored-dataset format, so
    # this name only locates the directory: the queries read it through
    # READ_AVRO (see `relation_sql`).
    FULL_SPLIT_AVRO = "scratch.hits_avro"
    # FULL_SPLIT_RUGO_262K converted to 1M-row ORC shards written by pyarrow.orc
    # (dev/clickbench/parquet_to_orc.py). Read through READ_ORC, as Avro is through
    # READ_AVRO (see `relation_sql`).
    FULL_SPLIT_ORC = "scratch.hits_orc"
    # FULL_SPLIT_RUGO_262K converted file by file to Vortex by the reference writer
    # (dev/clickbench/parquet_to_vortex.py). A stored dataset, as parquet is: read by name.
    FULL_SPLIT_VORTEX = "scratch.hits_vortex"
    # Remote Iceberg tables on AIStor (tests/performance/_common.py). Canon split is
    # the same files as FULL_SPLIT; canon single is upstream's hits.parquet. The rugo
    # split is FULL_SPLIT rewritten file by file (hits_N kept), 64k-row row groups in
    # blocks of 4, time columns typed - `dev/rewrite_parquet_layout.py
    # --retype-clickbench`, the ClickBench rewritten entry's load - so NOT the same
    # files as FULL_SPLIT_RUGO_262K (a repack into part-NNN). Skene has no Iceberg
    # form, so no remote skene.
    AISTOR_CANON_SPLIT = "aistor.clickbench.hits_canon_split"
    AISTOR_CANON_SINGLE = "aistor.clickbench.hits_canon_single"
    AISTOR_RUGO_SPLIT = "aistor.clickbench.hits_rugo_typed_split"
    # Quick remote variants: files hits_0..hits_9 of each split (10M rows, the
    # same rows in both), for iteration in minutes rather than hours. Compared
    # against DuckDB reading the same table on AIStor (SAME_FILES_BASELINES).
    AISTOR_CANON_SPLIT_10 = "aistor.clickbench.hits_canon_split_10"
    AISTOR_RUGO_SPLIT_10 = "aistor.clickbench.hits_rugo_typed_split_10"
    # Local Iceberg table written by Opteryx from FULL_SPLIT with the ClickBench
    # opteryx-iceberg entry's create.sql / insert.sql, on a sqlite catalog and local
    # files (dev/clickbench/build_iceberg_local.py, tests/performance/_common.py).
    LOCAL_ICEBERG = "iceberg.clickbench.hits"


REMOTE_DATASETS = {
    Dataset.AISTOR_CANON_SPLIT,
    Dataset.AISTOR_CANON_SINGLE,
    Dataset.AISTOR_RUGO_SPLIT,
    Dataset.AISTOR_CANON_SPLIT_10,
    Dataset.AISTOR_RUGO_SPLIT_10,
}


DATASET = Dataset.FULL_SPLIT_RUGO_262K

# Format variant -> dataset. `--variant skene` runs the identical battery against
# the skene mirror (built by dev/parquet_to_skene.py) so the two formats are
# compared on the same queries, same machine, same iteration count.
#
# ⛔ Both entries pointed at FULL_SPLIT (parquet) until 2026-08-14, so
# `make clickbench-skene` built the skene mirror, announced "(skene)", and then
# benchmarked parquet. Every skene-vs-parquet figure produced before that date is
# parquet-vs-parquet and must not be quoted. The path assertion in
# `resolve_dataset_path` below is what stops a mis-wired variant recurring
# silently — a variant that cannot be located is a hard failure, never a
# fallback to another dataset.
VARIANT_DATASETS = {
    "": DATASET,
    "canon": Dataset.FULL_SPLIT,
    "canon-single": Dataset.FULL_SINGLE,
    "skene": Dataset.FULL_SPLIT_SKENE,
    "json": Dataset.FULL_SPLIT_JSON,
    "avro": Dataset.FULL_SPLIT_AVRO,
    "orc": Dataset.FULL_SPLIT_ORC,
    "vortex": Dataset.FULL_SPLIT_VORTEX,
    "iceberg": Dataset.LOCAL_ICEBERG,
    "aistor-canon-split": Dataset.AISTOR_CANON_SPLIT,
    "aistor-canon-single": Dataset.AISTOR_CANON_SINGLE,
    "aistor-rugo-split": Dataset.AISTOR_RUGO_SPLIT,
    "aistor-canon-split-10": Dataset.AISTOR_CANON_SPLIT_10,
    "aistor-rugo-split-10": Dataset.AISTOR_RUGO_SPLIT_10,
}

# Queries whose per-round spread exceeds this fraction of their own minimum are
# reported as UNSTABLE. An unstable query's minimum is not a usable signal: the
# machine moved under it, so a change measured against it is measuring the
# machine.
UNSTABLE_SPREAD = 0.45


def resolve_dataset_path(dataset: Dataset) -> str:
    """Map a Dataset's dotted relation name onto its on-disk directory.

    Raises rather than returning a sentinel: a benchmark that cannot find its
    dataset must stop, not fall through to whatever else is lying around. The
    repository root is derived from this file's location, not the working
    directory, so the answer does not change with where make was invoked from.
    """
    repo_root = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../../.."))
    path = os.path.join(repo_root, *dataset.value.split("."))
    if not os.path.isdir(path):
        raise FileNotFoundError(
            f"dataset {dataset.name} ({dataset.value}) resolves to {path}, which does not exist"
        )
    entries = os.listdir(path)
    if not entries:
        raise FileNotFoundError(
            f"dataset {dataset.name} ({dataset.value}) resolves to {path}, which is empty"
        )
    return path

def relation_sql(dataset: Dataset, dataset_path: str) -> str:
    """What `{DATASET}` becomes in a statement: the relation name, or for Avro and ORC -
    readable here only through READ_AVRO / READ_ORC - a read over the directory's files."""
    if dataset == Dataset.FULL_SPLIT_AVRO:
        return f"READ_AVRO('{dataset_path}/*.avro')"
    if dataset == Dataset.FULL_SPLIT_ORC:
        return f"READ_ORC('{dataset_path}/*.orc')"
    return dataset.value


# Variants whose ratio column is OUR OWN run of another dataset (its newest
# results CSV), not DuckDB: (dataset, label). `json` against canon - both are
# upstream's untuned data. `vortex` against the rugo parquet split it was converted
# from - the same rows - which is the acceptance measure of the Vortex reader
# (docs/VORTEX_FORMAT_PROPOSAL.md §9, D10): is Opteryx on Vortex faster than Opteryx on
# its own parquet? Needs a `make clickbench-rugo` results CSV to compare against.
OWN_BASELINES = {
    "json": (Dataset.FULL_SPLIT, "canon"),
    "vortex": (Dataset.FULL_SPLIT_RUGO_262K, "rugo parquet"),
}

# Variants whose ratio column is another engine reading the SAME files, not
# DuckDB on parquet: (label, results file relative to this directory, in the
# DuckDB runner's format; each query's BEST try is used). `avro` against
# `make clickbench-clickhouse-avro` (ClickHouse local over scratch/hits_avro), so
# the ratio compares engines, not formats. No such file means no ratio column -
# never the parquet baseline. (`make clickbench-duckdb-avro` writes the DuckDB
# equivalent; at ~50s a query it is not the default.)
#
# The AIStor 10-file variants compare to DuckDB's iceberg_scan over the same
# Iceberg table on AIStor (`make clickbench-duckdb-aistor-*-split-10`), not to
# DuckDB on local parquet - that ratio measured the network, not the engine.
# `iceberg` compares to DuckDB's iceberg_scan over the same local table
# (`make clickbench-duckdb-iceberg`).
SAME_FILES_BASELINES = {
    "iceberg": ("DuckDB", "../duckdb/results.local.iceberg.json"),
    "avro": ("ClickHouse", "../clickhouse/results.local.avro.json"),
    "orc": ("ClickHouse", "../clickhouse/results.local.orc.json"),
    "aistor-canon-split-10": ("DuckDB", "../duckdb/results.aistor.hits_canon_split_10.json"),
    "aistor-rugo-split-10": ("DuckDB", "../duckdb/results.aistor.hits_rugo_typed_split_10.json"),
}

# fmt:off
STATEMENTS = [

        ("/* 00 */ SELECT COUNT(*) FROM {DATASET};", None),
        ("/* 01 */ SELECT COUNT(*) FROM {DATASET} WHERE AdvEngineID <> 0;", None),
        ("/* 02 */ SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM {DATASET};", None),
        ("/* 03 */ SELECT AVG(UserID::INT64) FROM {DATASET};", None),
        ("/* 04 */ SELECT COUNT(DISTINCT UserID) FROM {DATASET};", None),
        ("/* 05 */ SELECT COUNT(DISTINCT SearchPhrase) FROM {DATASET};", None),
        ("/* 06 */ SELECT MIN(EventDate), MAX(EventDate) FROM {DATASET};", None),
        ("/* 07 */ SELECT AdvEngineID, COUNT(*) FROM {DATASET} WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC;", None),
        ("/* 08 */ SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM {DATASET} GROUP BY RegionID ORDER BY u DESC LIMIT 10;", None),
        ("/* 09 */ SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) FROM {DATASET} GROUP BY RegionID ORDER BY c DESC LIMIT 10;", None),
        ("/* 10 */ SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM {DATASET} WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10;", None),
        ("/* 11 */ SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM {DATASET} WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel ORDER BY u DESC LIMIT 10;", None),
        ("/* 12 */ SELECT SearchPhrase, COUNT(*) AS c FROM {DATASET} WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;", None),
        ("/* 13 */ SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM {DATASET} WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;", None),
        ("/* 14 */ SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM {DATASET} WHERE SearchPhrase <> '' GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10;", None),
        ("/* 15 */ SELECT UserID, COUNT(*) FROM {DATASET} GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10;", None),
        ("/* 16 */ SELECT UserID, SearchPhrase, COUNT(*) FROM {DATASET} GROUP BY UserID, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;", None),
        ("/* 17 */ SELECT UserID, SearchPhrase, COUNT(*) FROM {DATASET} GROUP BY UserID, SearchPhrase LIMIT 10;", None),
        ("/* 18 */ SELECT UserID, extract(minute FROM EventTime::TIMESTAMP[s]) AS m, SearchPhrase, COUNT(*) FROM {DATASET} GROUP BY UserID, extract(minute FROM EventTime::TIMESTAMP[s]), SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;", None),
        ("/* 19 */ SELECT UserID FROM {DATASET} WHERE UserID::INT64 = 435090932899640449;", None),
        ("/* 20 */ SELECT COUNT(*) FROM {DATASET} WHERE URL LIKE '%google%';", None),
        ("/* 21 */ SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM {DATASET} WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;", None),
        ("/* 22 */ SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) FROM {DATASET} WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;", None),
        ("/* 23 */ SELECT * FROM {DATASET} WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10;", None),
        ("/* 24 */ SELECT SearchPhrase FROM {DATASET} WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10;", None),
        ("/* 25 */ SELECT SearchPhrase FROM {DATASET} WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10;", None),
        ("/* 26 */ SELECT SearchPhrase FROM {DATASET} WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase LIMIT 10;", None),
        ("/* 27 */ SELECT CounterID, AVG(length(URL)) AS l, COUNT(*) AS c FROM {DATASET} WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;", None),
        ("/* 28 */ SELECT REGEXP_REPLACE(Referer, b'^https?://(?:www\\.)?([^/]+)/.*$', r'\\1') AS k, AVG(length(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM {DATASET} WHERE Referer <> '' GROUP BY REGEXP_REPLACE(Referer, b'^https?://(?:www\\.)?([^/]+)/.*$', r'\\1') HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;", None),
        ("/* 29 */ SELECT SUM(ResolutionWidth), SUM(ResolutionWidth + 1), SUM(ResolutionWidth + 2), SUM(ResolutionWidth + 3), SUM(ResolutionWidth + 4), SUM(ResolutionWidth + 5), SUM(ResolutionWidth + 6), SUM(ResolutionWidth + 7), SUM(ResolutionWidth + 8), SUM(ResolutionWidth + 9), SUM(ResolutionWidth + 10), SUM(ResolutionWidth + 11), SUM(ResolutionWidth + 12), SUM(ResolutionWidth + 13), SUM(ResolutionWidth + 14), SUM(ResolutionWidth + 15), SUM(ResolutionWidth + 16), SUM(ResolutionWidth + 17), SUM(ResolutionWidth + 18), SUM(ResolutionWidth + 19), SUM(ResolutionWidth + 20), SUM(ResolutionWidth + 21), SUM(ResolutionWidth + 22), SUM(ResolutionWidth + 23), SUM(ResolutionWidth + 24), SUM(ResolutionWidth + 25), SUM(ResolutionWidth + 26), SUM(ResolutionWidth + 27), SUM(ResolutionWidth + 28), SUM(ResolutionWidth + 29), SUM(ResolutionWidth + 30), SUM(ResolutionWidth + 31), SUM(ResolutionWidth + 32), SUM(ResolutionWidth + 33), SUM(ResolutionWidth + 34), SUM(ResolutionWidth + 35), SUM(ResolutionWidth + 36), SUM(ResolutionWidth + 37), SUM(ResolutionWidth + 38), SUM(ResolutionWidth + 39), SUM(ResolutionWidth + 40), SUM(ResolutionWidth + 41), SUM(ResolutionWidth + 42), SUM(ResolutionWidth + 43), SUM(ResolutionWidth + 44), SUM(ResolutionWidth + 45), SUM(ResolutionWidth + 46), SUM(ResolutionWidth + 47), SUM(ResolutionWidth + 48), SUM(ResolutionWidth + 49), SUM(ResolutionWidth + 50), SUM(ResolutionWidth + 51), SUM(ResolutionWidth + 52), SUM(ResolutionWidth + 53), SUM(ResolutionWidth + 54), SUM(ResolutionWidth + 55), SUM(ResolutionWidth + 56), SUM(ResolutionWidth + 57), SUM(ResolutionWidth + 58), SUM(ResolutionWidth + 59), SUM(ResolutionWidth + 60), SUM(ResolutionWidth + 61), SUM(ResolutionWidth + 62), SUM(ResolutionWidth + 63), SUM(ResolutionWidth + 64), SUM(ResolutionWidth + 65), SUM(ResolutionWidth + 66), SUM(ResolutionWidth + 67), SUM(ResolutionWidth + 68), SUM(ResolutionWidth + 69), SUM(ResolutionWidth + 70), SUM(ResolutionWidth + 71), SUM(ResolutionWidth + 72), SUM(ResolutionWidth + 73), SUM(ResolutionWidth + 74), SUM(ResolutionWidth + 75), SUM(ResolutionWidth + 76), SUM(ResolutionWidth + 77), SUM(ResolutionWidth + 78), SUM(ResolutionWidth + 79), SUM(ResolutionWidth + 80), SUM(ResolutionWidth + 81), SUM(ResolutionWidth + 82), SUM(ResolutionWidth + 83), SUM(ResolutionWidth + 84), SUM(ResolutionWidth + 85), SUM(ResolutionWidth + 86), SUM(ResolutionWidth + 87), SUM(ResolutionWidth + 88), SUM(ResolutionWidth + 89) FROM {DATASET};", None),
        ("/* 30 */ SELECT SearchEngineID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM {DATASET} WHERE SearchPhrase <> '' GROUP BY SearchEngineID, ClientIP ORDER BY c DESC LIMIT 10;", None),
        ("/* 31 */ SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM {DATASET} WHERE SearchPhrase <> '' GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10;", None),
        ("/* 32 */ SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM {DATASET} GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10;", None),
        ("/* 33 */ SELECT URL, COUNT(*) AS c FROM {DATASET} GROUP BY URL ORDER BY c DESC LIMIT 10;", None),
        ("/* 34 */ SELECT 1, URL, COUNT(*) AS c FROM {DATASET} GROUP BY 1, URL ORDER BY c DESC LIMIT 10;", None),
        ("/* 35 */ SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c FROM {DATASET} GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3 ORDER BY c DESC LIMIT 10;", None),
        ("/* 36 */ SELECT URL, COUNT(*) AS PageViews FROM {DATASET} WHERE CounterID = 62 AND EventDate::DATE >= '2013-07-01'::DATE AND EventDate::DATE <= '2013-07-31'::DATE AND DontCountHits = 0 AND IsRefresh = 0 AND URL <> '' GROUP BY URL ORDER BY PageViews DESC LIMIT 10;", None),
        ("/* 37 */ SELECT Title, COUNT(*) AS PageViews FROM {DATASET} WHERE CounterID = 62 AND EventDate::DATE >= '2013-07-01'::DATE AND EventDate::DATE <= '2013-07-31'::DATE AND DontCountHits = 0 AND IsRefresh = 0 AND Title <> '' GROUP BY Title ORDER BY PageViews DESC LIMIT 10;", None),
        ("/* 38 */ SELECT URL, COUNT(*) AS PageViews FROM {DATASET} WHERE CounterID = 62 AND EventDate::DATE >= '2013-07-01'::DATE AND EventDate::DATE <= '2013-07-31'::DATE AND IsRefresh = 0 AND IsLink <> 0 AND IsDownload = 0 GROUP BY URL ORDER BY PageViews DESC LIMIT 10 OFFSET 1000;", None),
        ("/* 39 */ SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, COUNT(*) AS PageViews FROM {DATASET} WHERE CounterID = 62 AND EventDate::DATE >= '2013-07-01'::DATE AND EventDate::DATE <= '2013-07-31'::DATE AND IsRefresh = 0 GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END, URL ORDER BY PageViews DESC LIMIT 10 OFFSET 1000;", None),
        ("/* 40 */ SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM {DATASET} WHERE CounterID = 62 AND EventDate::DATE >= '2013-07-01'::DATE AND EventDate::DATE <= '2013-07-31'::DATE AND IsRefresh = 0 AND TraficSourceID IN (-1, 6) AND RefererHash::INT64 = 3594120000172545465 GROUP BY URLHash, EventDate ORDER BY PageViews DESC LIMIT 10 OFFSET 100;", None),
        ("/* 41 */ SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM {DATASET} WHERE CounterID = 62 AND EventDate::DATE >= '2013-07-01'::DATE AND EventDate::DATE <= '2013-07-31'::DATE AND IsRefresh = 0 AND DontCountHits = 0 AND URLHash::INT64 = 2868770270353813622 GROUP BY WindowClientWidth, WindowClientHeight ORDER BY PageViews DESC LIMIT 10 OFFSET 10000;", None),
        ("/* 42 */ SELECT TRUNC(EventTime::TIMESTAMP[s], 'minute') AS M, COUNT(*) AS PageViews FROM {DATASET} WHERE CounterID = 62 AND EventDate::DATE >= '2013-07-14'::DATE AND EventDate::DATE <= '2013-07-15'::DATE AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY TRUNC(EventTime::TIMESTAMP[s], 'minute') ORDER BY M LIMIT 10 OFFSET 1000;", None),
]

# The 15 queries proposed upstream in ClickHouse/ClickBench#1489 ("Additional
# queries for ClickBench", OPEN, not merged as of 2026-10-23), translated from
# its duckdb-parquet/queries.sql. The PR numbers them Q44-Q58 (1-based); here
# they continue the 0-based numbering above, so PR Q44 is /* 43 */. Run with
# `--extended` (`make clickbench-rugo-extended`).
#
# Translations:
#   48, 49  count(*) FILTER (WHERE ...) -> COUNT(* WHERE ...), the only spelling
#           we accept; REGEXP_MATCHES -> RLIKE, strpos -> POSITION(... IN ...).
#   50      upstream's EventTime is BIGINT epoch seconds, so `EventTime - lag(...)`
#           is an integer and COALESCE falls back to EventTime. Ours is typed
#           (TIMESTAMP on the rugo mirror), where the difference is an INTERVAL
#           COALESCE refuses - so the arithmetic is done on EXTRACT(epoch ...),
#           which keeps upstream's integer-seconds answer on every dataset.
#   53      substr(URL, 1, 8) -> SUBSTRING(URL FROM 1 FOR 8).
#   54, 55  percentile_cont(...) WITHIN GROUP is EXACT; we have no exact
#           percentile (MEDIAN and APPROX_PERCENTILE only). Left as written, so
#           they FAIL - an approximate stand-in would time different work.
#   56      hour(toDateTime(EventTime)) -> EXTRACT(hour FROM EventTime::TIMESTAMP[s]).
EXTENDED_STATEMENTS = [
        ("/* 43 */ SELECT UserID, RANK() OVER (ORDER BY EventTime) AS r FROM {DATASET} ORDER BY r DESC LIMIT 10;", None),
        ("/* 44 */ SELECT * FROM {DATASET} ORDER BY ClientIP, EventTime LIMIT 100;", None),
        ("/* 45 */ SELECT CounterID, AVG(length(Referer)) AS l FROM {DATASET} WHERE Referer <> '' GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;", None),
        ("/* 46 */ SELECT BrowserCountry, BrowserLanguage, COUNT(*) AS c FROM {DATASET} GROUP BY BrowserCountry, BrowserLanguage ORDER BY c DESC LIMIT 10;", None),
        ("/* 47 */ SELECT Title, URL, COUNT(*) AS c FROM {DATASET} GROUP BY Title, URL ORDER BY c DESC LIMIT 10;", None),
        ("/* 48 */ SELECT COUNT(* WHERE NOT URL RLIKE '^https') FROM {DATASET};", None),
        ("/* 49 */ SELECT COUNT(* WHERE POSITION('google' IN URL) > 0) FROM {DATASET};", None),
        ("/* 50 */ SELECT CounterID, COALESCE(EXTRACT(epoch FROM EventTime::TIMESTAMP[s]) - LAG(EXTRACT(epoch FROM EventTime::TIMESTAMP[s])) OVER (PARTITION BY CounterID ORDER BY EventTime), EXTRACT(epoch FROM EventTime::TIMESTAMP[s])) AS dt FROM {DATASET} WHERE CounterID = 62 ORDER BY dt DESC LIMIT 10;", None),
        ("/* 51 */ SELECT MIN(URL), MAX(URL) FROM {DATASET};", None),
        ("/* 52 */ SELECT URL, length(URL) AS l FROM {DATASET} ORDER BY l DESC LIMIT 10;", None),
        ("/* 53 */ SELECT SUBSTRING(URL FROM 1 FOR 8) AS p, COUNT(*) AS c FROM {DATASET} GROUP BY p ORDER BY c DESC LIMIT 10;", None),
        ("/* 54 */ SELECT PERCENTILE_CONT(0.1) WITHIN GROUP (ORDER BY ResponseEndTiming), PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ResponseEndTiming), PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY ResponseEndTiming) FROM {DATASET} WHERE ResponseEndTiming > 0;", None),
        ("/* 55 */ SELECT PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY ResponseEndTiming) FROM {DATASET} WHERE ResponseEndTiming > 0;", None),
        ("/* 56 */ SELECT EXTRACT(hour FROM EventTime::TIMESTAMP[s]) AS h, COUNT(*) AS c FROM {DATASET} GROUP BY h ORDER BY h;", None),
        ("/* 57 */ SELECT EventTime, COUNT(*) AS c FROM {DATASET} GROUP BY EventTime ORDER BY c DESC LIMIT 10;", None),
]
# fmt:on


@pytest.mark.parametrize("statement, exception", STATEMENTS)
def test_sql_battery(statement: str, exception: Optional[Exception]):
    """
    Test an battery of statements
    """

    from opteryx.exceptions import MissingSqlStatement, UnsupportedSyntaxError

    session = None
    try:
        # execute_to_morsels avoids Arrow conversion overhead
        session = opteryx.session()
        for _ in session.execute_to_morsels(statement):
            pass
        assert exception is None, (
            f"Exception {exception} not raised but expected\n{format_sql(statement)}"
        )
    except AssertionError as error:
        raise error
    except UnsupportedSyntaxError:
        # Draken flag is on; unsupported shapes are allowed to error
        pytest.skip("query not supported by Draken aggregator")
    except MissingSqlStatement:
        # comment-only or empty statements can be skipped
        pytest.skip("no actual SQL statement")
    except Exception as error:
        if not type(error) == exception:
            raise ValueError(
                f"{format_sql(statement)}\nQuery failed with error {type(error)} but error {exception} was expected"
            ) from error
    finally:
        if session is not None:
            session.close()


if __name__ == "__main__":  # pragma: no cover
    # Running in the IDE we do some formatting - it's not functional but helps when reading the outputs.

    import argparse
    import csv
    import gc
    import json
    import statistics
    import subprocess
    import tempfile
    import time

    # Shared with the JOB/TPC-H runners so one analysis tool reads every history.
    sys.path.insert(1, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../.."))
    from _common import AISTOR_WAREHOUSE
    from _common import aistor_network_path
    from _common import check_network_path_unchanged
    from _common import open_results_csv
    from _common import LOCAL_ICEBERG_DIR
    from _common import register_aistor_workspace
    from _common import register_local_iceberg_workspace

    parser = argparse.ArgumentParser(description="ClickBench Performance Test")
    parser.add_argument(
        "--iterations",
        type=int,
        default=5,
        help="Runs of each query, all in that query's own process (default: 5)",
    )
    parser.add_argument(
        "--query-index",
        type=int,
        default=None,
        help=argparse.SUPPRESS,  # internal: run ONE query as a child process (see below)
    )
    parser.add_argument(
        "--json",
        type=str,
        default=None,
        help="Write timings and provenance to this path (default: write nothing)",
    )
    parser.add_argument(
        "--duckdb-baseline",
        type=str,
        default=None,
        help="Path to DuckDB baseline results JSON (defaults to duckdb.local.json if present, then duckdb.c6a.4xlarge.json)",
    )
    parser.add_argument(
        "--profile",
        action="store_true",
        default=False,
        help="After the benchmark, run a tracing pass (EXPLAIN ANALYZE) and report "
        "per-operator self-time, per-query and aggregated across the suite.",
    )
    parser.add_argument(
        "--variant",
        type=str,
        default="",
        choices=sorted(VARIANT_DATASETS),
        help="Dataset format variant: `canon` runs against the upstream 100-file "
        "split (scratch/hits); `canon-single` against upstream's single hits.parquet "
        "(scratch/hits_single); `skene` runs against the skene mirror; "
        "`json` runs against upstream's hits.json.gz split into zstd shards (scratch/hits_json); "
        "`avro` runs READ_AVRO over the rugo split converted to deflate Avro shards (scratch/hits_avro); "
        "`orc` runs READ_ORC over the rugo split converted to zstd ORC shards written by pyarrow (scratch/hits_orc); "
        "`vortex` runs over the rugo split converted to Vortex by the reference writer (scratch/hits_vortex); "
        "`iceberg` against a local Iceberg table Opteryx wrote from scratch/hits (scratch/hits_iceberg); "
        "`aistor-*` against the remote Iceberg tables on AIStor "
        "(default: the rugo 262k-row-group split, scratch/hits_rugo_262k)",
    )
    parser.add_argument(
        "--extended",
        action="store_true",
        default=False,
        help="Append the 15 queries proposed in ClickHouse/ClickBench#1489 (Q43-Q57) "
        "to the standard 43",
    )
    args = parser.parse_args()

    if args.extended:
        STATEMENTS = STATEMENTS + EXTENDED_STATEMENTS

    DATASET = VARIANT_DATASETS[args.variant]
    if DATASET in REMOTE_DATASETS:
        # Remote: the catalog answers whether the table exists - a missing one
        # fails every query, it is never swapped for a local copy.
        register_aistor_workspace()
        dataset_path = f"iceberg {os.environ['AISTOR_ENDPOINT']} warehouse {AISTOR_WAREHOUSE}"
        dataset_entries = "remote"
    elif DATASET == Dataset.LOCAL_ICEBERG:
        # The catalog answers whether the table exists; the directory check only
        # stops a run against a build that never happened.
        if not os.path.isfile(os.path.join(LOCAL_ICEBERG_DIR, "catalog.db")):
            raise FileNotFoundError(f"{LOCAL_ICEBERG_DIR} has no catalog - run make clickbench-iceberg")
        register_local_iceberg_workspace()
        dataset_path = LOCAL_ICEBERG_DIR
        dataset_entries = "iceberg"
    else:
        # Hard-fails if the variant's dataset is absent or empty. `--variant skene`
        # silently ran against parquet for as long as the mapping was wrong; the only
        # defence against the next mis-wiring is refusing to run on a dataset we
        # cannot locate.
        dataset_path = resolve_dataset_path(DATASET)
        dataset_entries = len(os.listdir(dataset_path))
    RELATION = relation_sql(DATASET, dataset_path)

    if args.query_index is not None:
        # Child: one query in its own process, the shape ClickBench's own driver
        # and wrenchy-bench use (fresh process per query, repeats in that
        # process). Process-scoped state — the footer/schema caches, the chunk
        # cache — therefore only ever holds THIS query's working set; one process
        # running the whole battery measures cross-query cache churn instead.
        # One "RESULT <json>" line per run; a failing run ends the child.
        statement = STATEMENTS[args.query_index][0].replace("{DATASET}", RELATION)
        warm_session = opteryx.session()
        try:
            for _ in warm_session.execute_to_morsels(f"SELECT COUNT(*) FROM {RELATION};"):
                pass
        finally:
            warm_session.close()
        for _run in range(args.iterations):
            gc.collect()
            session = opteryx.session()
            start = time.monotonic_ns()
            try:
                for _ in session.execute_to_morsels(statement):
                    pass
                print("RESULT " + json.dumps({"ms": (time.monotonic_ns() - start) / 1e6}), flush=True)
            except Exception as error:
                print(
                    "RESULT "
                    + json.dumps(
                        {
                            "ms": (time.monotonic_ns() - start) / 1e6,
                            "error": f"{type(error).__name__}: {error}",
                        }
                    ),
                    flush=True,
                )
                break
            finally:
                session.close()
        sys.exit(0)

    repo_root = os.path.abspath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "../../../..")
    )

    # Resolve DuckDB baseline path: prefer local results if present
    _script_dir = os.path.dirname(os.path.abspath(__file__))
    _duckdb_dir = os.path.join(_script_dir, "..", "duckdb")
    _local = os.path.join(_duckdb_dir, "results.local.json")
    # _local = os.path.join(_duckdb_dir, "results.local.single_thread.json")
    _remote = os.path.join(_duckdb_dir, "results.c6a.4xlarge.json")
    if args.duckdb_baseline is None and args.extended:
        # One DuckDB run of all 58 (`make clickbench-duckdb-extended`), never the
        # 43-query file: a ratio column drawn from two DuckDB sessions would put
        # the new queries on a different machine state from the old. Missing
        # file = no ratio column.
        args.duckdb_baseline = os.path.join(_duckdb_dir, "results.local.extended.json")
    elif args.duckdb_baseline is None:
        if os.path.exists(_local):
            args.duckdb_baseline = _local
        else:
            args.duckdb_baseline = _remote

    # Load DuckDB baseline results
    duckdb_results = None
    duckdb_machine = None
    if args.variant not in SAME_FILES_BASELINES and os.path.exists(args.duckdb_baseline):
        with open(args.duckdb_baseline, "r") as f:
            duckdb_data = json.load(f)
            # Use the warm2 (second warm run) for comparison
            duckdb_results = [result[2] for result in duckdb_data.get("result", [])]
            duckdb_machine = duckdb_data.get("machine", args.duckdb_baseline)

    # The ratio column's baseline: per-query milliseconds (None = no ratio for
    # that query). DuckDB-on-parquet for every variant except those in
    # OWN_BASELINES, which are compared to OUR OWN run of another dataset (its
    # newest results CSV, best ok run per query): `json` to canon - both are
    # upstream's untuned data, so the ratio shows where the JSON path stops
    # scaling with the work, not how far DuckDB is ahead. No such CSV means no
    # ratio column — that run is never started from here. `avro` is compared to
    # another engine reading the same Avro files (SAME_FILES_BASELINES).
    baseline_ms = None
    baseline_name = "DuckDB"
    baseline_source = None
    if args.variant in OWN_BASELINES:
        baseline_dataset, baseline_name = OWN_BASELINES[args.variant]
        own_dir = os.path.join(_script_dir, "results", baseline_dataset.name)
        own_csvs = sorted(
            (os.path.join(own_dir, name) for name in os.listdir(own_dir) if name.endswith(".csv")),
            key=os.path.getmtime,
        ) if os.path.isdir(own_dir) else []
        if own_csvs:
            baseline_source = own_csvs[-1]
            best: dict = {}
            with open(baseline_source, newline="") as f:
                for row in csv.DictReader(f):
                    if row["status"] == "ok":
                        ms = float(row["elapsed_ms"])
                        best[row["query"]] = min(ms, best.get(row["query"], ms))
            baseline_ms = [best.get(f"Q{index:02d}") for index in range(len(STATEMENTS))]
    elif args.variant in SAME_FILES_BASELINES:
        baseline_name, relative = SAME_FILES_BASELINES[args.variant]
        same_files = os.path.normpath(os.path.join(_script_dir, relative))
        if os.path.exists(same_files):
            with open(same_files, "r") as f:
                same_data = json.load(f)
            baseline_source = f"{same_files} ({same_data.get('system')}, best try)"
            tries = same_data.get("result", [])
            baseline_ms = [
                min(t for t in tries[index] if t is not None) * 1000
                if index < len(tries) and any(t is not None for t in tries[index])
                else None
                for index in range(len(STATEMENTS))
            ]
    elif duckdb_results:
        baseline_source = f"{duckdb_machine} (warm2 times)"
        baseline_ms = [
            duckdb_results[index] * 1000 if index < len(duckdb_results) else None
            for index in range(len(STATEMENTS))
        ]

    def format_ratio(opteryx_ms: float, base_ms: float) -> str:
        """Format ratio with color coding based on performance."""
        # DuckDB records seconds to the millisecond, and answers some queries
        # (Q00's COUNT(*)) from metadata in under 1ms - a 0.0 baseline. There is
        # no ratio to a time below the baseline's resolution.
        if base_ms <= 0:
            return "[n/a]"
        ratio = opteryx_ms / base_ms
        ratio_str = f"[{ratio:.2f}x]"

        # Color codes based on ratio thresholds
        if ratio <= 0.25:
            return f"\033[1;38;2;34;197;94m{ratio_str}\033[0m"  # Pure bright green
        elif ratio <= 0.6:
            return f"\033[38;2;72;209;204m{ratio_str}\033[0m"
        elif ratio <= 1.0:
            return f"\033[38;2;255;165;0m{ratio_str}\033[0m"
        else:
            return f"\033[38;2;255;69;69m{ratio_str}\033[0m"

    def git_fact(*argv: str) -> str:
        """Read-only git probe. Reports unavailability rather than hiding it."""
        proc = subprocess.run(["git", *argv], capture_output=True, text=True, cwd=repo_root)
        if proc.returncode != 0:
            return "unavailable"
        return proc.stdout.strip()

    # Provenance. A timing without this is not reproducible and must not be
    # quoted; collecting it is cheap and it is printed whether or not --json is
    # given. Build flags are read from the environment as a statement of what
    # this shell would build with — the compiled extensions do not record the
    # flags they were built with, so this is NOT proof of how they were built.
    git_sha = git_fact("rev-parse", "--short", "HEAD")
    git_dirty = git_fact("status", "--porcelain")
    # Read in the parent only: the per-query children never use it.
    network = aistor_network_path() if DATASET in REMOTE_DATASETS else "local"
    provenance = {
        "opteryx_version": opteryx.__version__,
        "opteryx_build": opteryx.__build__,
        "git_sha": git_sha,
        "git_clean": (git_dirty == "") if git_dirty != "unavailable" else "unavailable",
        "python": sys.version.split()[0],
        "gil_enabled": sys._is_gil_enabled(),
        "cpu_count": os.cpu_count(),
        "dataset": DATASET.name,
        "dataset_relation": RELATION,
        "dataset_path": dataset_path,
        "dataset_entries": dataset_entries,
        "network": network,
        "battery": f"{'extended (ClickBench#1489)' if args.extended else 'standard'}, {len(STATEMENTS)} queries",
        "rounds": args.iterations,
        "process": "one per query",
        "preload": os.environ.get("DYLD_INSERT_LIBRARIES") or os.environ.get("LD_PRELOAD") or "none",
        "env_lto": os.environ.get("OPTERYX_ENABLE_LTO", "unset"),
        "env_pgo": os.environ.get("OPTERYX_ENABLE_PGO", "unset"),
    }

    start_suite = time.monotonic_ns()
    passed: int = 0
    failed: int = 0
    sum_min_ms: float = 0.0  # Σ per-query best (minimum) time — the headline total
    sum_base_min_ms: float = 0.0  # Σ ratio baseline over the same queries
    failures = []

    print(f"{'=' * 88}")
    print("CLICKBENCH WARM PERFORMANCE BENCHMARK")
    print(f"{'=' * 88}")
    for key, value in provenance.items():
        print(f"  {key:<20} {value}")
    if baseline_ms is not None:
        print(f"  {'ratio_baseline':<20} {baseline_name}: {os.path.relpath(baseline_source, repo_root) if args.variant in OWN_BASELINES else baseline_source}")
        print(
            f"  ⚠ the {baseline_name} column is ORIENTATION ONLY — a stored baseline from another\n"
            "    session and thermal state. It is not an interleaved A/B and must not be\n"
            "    quoted as one."
        )
    print(f"{'=' * 88}\n")

    # Cold start, outside the measured battery: the first query through the
    # process pays module-level lazy imports and first-touch allocation that no
    # subsequent query pays. Reported, never folded into a query's timing.
    print("Warming up (cold start)...")
    start = time.monotonic_ns()
    warm_session = opteryx.session()
    try:
        for _ in warm_session.execute_to_morsels(f"SELECT COUNT(*) FROM {RELATION};"):
            pass
        cold_time_ms = (time.monotonic_ns() - start) / 1e6
        print(f"Cold start: {cold_time_ms:.2f}ms\n")
    finally:
        warm_session.close()

    # Each query runs in its own child process (see the --query-index branch
    # above), all of its runs back to back. This is query-major, so it gives up
    # the round-robin that used to spread thermal drift across every query: a
    # query that lands on the machine's ramp takes the ramp. An A/B of two builds
    # must still interleave the builds (ABBA), as before.
    print(f"RUNNING CLICKBENCH BATTERY OF {len(STATEMENTS)} QUERIES × {args.iterations} RUNS (one process per query)\n")
    timings: dict = {index: [] for index in range(len(STATEMENTS))}
    dead: set = set()

    # Per-run history, one file per invocation, named <sha>-<utc>.csv — the same
    # convention and (minus row_count, which this battery does not collect) the
    # same columns as tests/performance/job/results, so the two histories can be
    # diffed by the same script.
    #
    # Split by DATASET, not pooled: the parquet and skene batteries are the same
    # queries over different storage, and their totals differ by enough that one
    # pooled directory would invite comparing a run of one against a run of the
    # other. Two directories make that mistake impossible rather than merely
    # discouraged. The extended battery is split off the same way: its total
    # covers 58 queries, not 43.
    csv_writer, csv_path, csv_handle = open_results_csv(
        os.path.join(
            os.path.dirname(os.path.abspath(__file__)),
            "results",
            f"{DATASET.name}_EXTENDED" if args.extended else DATASET.name,
        ),
        fieldnames=["query", "run", "status", "elapsed_ms", "duckdb_min_ms", "network", "error"],
    )

    def record(query_num: str, run_ix: int, status: str, elapsed_ms: float, index: int, error: str) -> None:
        """Append one measured run. Flushed per row so an interrupted or crashed
        battery still leaves the rounds it did complete on disk."""
        duckdb_ms = ""
        if duckdb_results and index < len(duckdb_results):
            duckdb_ms = f"{duckdb_results[index] * 1000:.3f}"
        csv_writer.writerow(
            {
                "query": query_num,
                "run": run_ix,
                "status": status,
                "elapsed_ms": f"{elapsed_ms:.3f}",
                "duckdb_min_ms": duckdb_ms,
                "network": network,
                "error": error,
            }
        )
        csv_handle.flush()

    child_argv = [
        sys.executable,
        os.path.abspath(__file__),
        "--variant",
        args.variant,
        "--iterations",
        str(args.iterations),
        *(["--extended"] if args.extended else []),
        "--query-index",
    ]
    for index, (statement, _err) in enumerate(STATEMENTS):
        statement = statement.replace("{DATASET}", RELATION)
        query_num = f"Q{index:02d}"
        # Stream the child's RESULT lines so each run's time is printed as it
        # lands; the finished line is then rewritten in place (CR) with colour.
        # stderr goes to a file, not a pipe, so a chatty child cannot fill the
        # pipe and deadlock against the stdout read.
        print(f"  {query_num} {args.iterations} runs (", end="", flush=True)
        error = ""
        with tempfile.TemporaryFile(mode="w+") as stderr_file:
            proc = subprocess.Popen(child_argv + [str(index)], stdout=subprocess.PIPE, stderr=stderr_file, text=True)
            for line in proc.stdout:
                if not line.startswith("RESULT "):
                    continue
                result = json.loads(line[len("RESULT "):])
                run_ix = len(timings[index]) + 1
                if "error" in result:
                    error = result["error"]
                    record(query_num, run_ix, "error", result["ms"], index, error)
                    break
                timings[index].append(result["ms"])
                record(query_num, run_ix, "ok", result["ms"], index, "")
                print(f"{', ' if run_ix > 1 else ''}{result['ms'] / 1000:5.2f}", end="", flush=True)
            proc.stdout.close()
            proc.wait()
            stderr_file.seek(0)
            stderr_text = stderr_file.read()
        if not error and (proc.returncode != 0 or len(timings[index]) != args.iterations):
            # The child died (or the warm-up query raised): its traceback is the error.
            stderr_tail = stderr_text.strip().splitlines()
            error = (
                f"child exited {proc.returncode} after {len(timings[index])}/{args.iterations} runs: "
                f"{stderr_tail[-1] if stderr_tail else 'no stderr'}"
            )
            record(query_num, len(timings[index]) + 1, "error", 0.0, index, error)
        if error:
            # A query that cannot run is a failure with its error attached,
            # never a skip and never a fast time.
            dead.add(index)
            timings[index] = []
            failures.append((statement, error))
            failed += 1
            print(f"\r\033[K  {query_num} FAILED: {error[:90]}")
            continue
        runs = timings[index]
        fastest = runs.index(min(runs))
        slowest = runs.index(max(runs))
        cells = []
        for run_ix, run_ms in enumerate(runs):
            cell = f"{run_ms / 1000:5.2f}"
            if run_ix == fastest:
                cell = f"\033[38;2;34;197;94m{cell}\033[0m"
            elif run_ix == slowest:
                cell = f"\033[38;2;255;69;69m{cell}\033[0m"
            cells.append(cell)
        line = f"\r\033[K  {query_num} {len(runs)} runs ({', '.join(cells)})"
        if baseline_ms is not None and baseline_ms[index] is not None:
            line += f" {format_ratio(min(runs), baseline_ms[index])}"
        print(line)

    csv_handle.close()

    print()
    print(f"History: {os.path.relpath(csv_path, repo_root)}\n")
    header = f"{'Query':<7} {'Min':>11} {'Median':>11} {'Max':>11} {'Spread':>9}  {'Rounds':<8}"
    if baseline_ms is not None:
        header += f" vs {baseline_name}"
    print(header)
    print("-" * (len(header) + 4))

    unstable = []
    for index in range(len(STATEMENTS)):
        query_num = f"Q{index:02d}"
        times = timings[index]
        if not times:
            print(f"{query_num:<7} {'FAILED':>11}")
            continue

        min_time = min(times)
        max_time = max(times)
        med_time = statistics.median(times)
        spread = (max_time - min_time) / min_time if min_time > 0 else 0.0
        spread_str = f"{spread * 100:>8.1f}%"
        if spread > UNSTABLE_SPREAD:
            unstable.append((query_num, spread))
            spread_str = f"\033[38;2;255;165;0m{spread * 100:>8.1f}%\033[0m"

        row = (
            f"{query_num:<7} {min_time:>9.2f}ms {med_time:>9.2f}ms {max_time:>9.2f}ms "
            f"{spread_str}  {len(times):<8}"
        )
        if baseline_ms is not None and baseline_ms[index] is not None:
            row += f" {format_ratio(min_time, baseline_ms[index])}"
            sum_base_min_ms += baseline_ms[index]
        print(row)

        sum_min_ms += min_time
        passed += 1

    print("--- ✅ \033[0;32mdone\033[0m")

    if unstable:
        print(
            f"\n\033[38;2;255;165;0m{len(unstable)} UNSTABLE QUERIES\033[0m "
            f"(spread > {UNSTABLE_SPREAD * 100:.0f}% of their own minimum — the machine moved "
            f"under them, so their minimum is not a usable signal):"
        )
        if args.iterations < 3:
            print(
                "  ⚠ with 2 rounds, spread is one difference rather than a distribution and\n"
                "    over-reports. Re-run at --iterations 3 or more before acting on this list."
            )
        for query_num, spread in sorted(unstable, key=lambda x: -x[1]):
            print(f"  {query_num}  {spread * 100:.1f}%")

    if args.profile:
        import collections

        from opteryx.utils.plan_telemetry import collect_plan_telemetry
        
        # Real per-operator self-time only exists once the query has actually run:
        # the physical-plan Python objects never execute on the native engine (the
        # C++ engine does), so their own execution_time/sensors() counters stay
        # zero — plan_telemetry.collect_plan_telemetry() is what overlays the native engine's
        # per-identity readings (telemetry._reading["native_op_stats"]) back onto
        # the plan nodes; it's the same lookup EXPLAIN ANALYZE uses
        # for its own self-time column. We drive each query via EXPLAIN ANALYZE in
        # a SEPARATE pass — the benchmark numbers above stay tracing-free and honest.
        print(f"\n{'=' * 80}")
        print("PER-OPERATOR PROFILE (tracing pass — EXPLAIN ANALYZE self-time)")
        print(f"{'=' * 80}\n")

        suite_self = collections.defaultdict(int)  # operator name -> self_time ns
        suite_plan_ns = 0
        suite_exec_ns = 0
        per_query_rows = []  # (query_num, exec_ms, top_operator, top_share)
        # Sub-phase breakdowns for the two operators that dominate suite_self above —
        # the GROUP BY phase timers (per operator, groupby_diagnostics) and the Parquet
        # decoder's phase timers (per scan, io_scan_diagnostics), both from the query's telemetry.
        suite_gb_phase = collections.defaultdict(float)  # groupby phase -> seconds
        suite_pq_phase = collections.defaultdict(float)  # parquet decode phase -> seconds

        for index, (statement, _err) in enumerate(STATEMENTS):
            statement = statement.replace("{DATASET}", RELATION)
            query_num = f"Q{index:02d}"
            gc.collect()
            session = None
            try:
                session = opteryx.session()
                for _ in session.execute_to_morsels(f"EXPLAIN ANALYZE {statement}"):
                    pass

                node_stats_by_nid = collect_plan_telemetry(session._plan)
                op_self = collections.defaultdict(int)
                for nid in session._plan.nodes():
                    node = session._plan[nid]
                    if node is None or node.name in ("Explain", "Exit"):
                        continue
                    stat = node_stats_by_nid.get(nid)
                    if stat is None:
                        continue
                    op_self[node.name] += stat.get("self_time", 0)

                for name, t in op_self.items():
                    suite_self[name] += t
                suite_plan_ns += session._telemetry.time_planning
                suite_exec_ns += session._telemetry.time_executing

                # Per GROUP BY / DISTINCT operator (groupby_tel.hpp), in the query's telemetry.
                for gb in session.telemetry.get("groupby_diagnostics", []):
                    for phase in ("hash", "probe", "apply"):
                        suite_gb_phase[f"{phase}_s"] += gb[f"{phase}_ns"] / 1e9
                # The scans' decode counters (rugo telemetry.hpp), per scan in io_scan_diagnostics.
                for diag in session.telemetry.get("io_scan_diagnostics", []):
                    for phase, value in diag["decode"].items():
                        if phase.endswith("_ns"):
                            suite_pq_phase[phase] += value / 1e9

                total = sum(op_self.values()) or 1
                top_name, top_t = max(op_self.items(), key=lambda x: x[1], default=("-", 0))
                per_query_rows.append(
                    (query_num, total / 1e6, top_name, 100.0 * top_t / total)
                )
            except opteryx.exceptions.MissingSqlStatement:
                continue
            except Exception as e:  # noqa: BLE001 - profiling is best-effort
                per_query_rows.append((query_num, 0.0, f"ERROR: {str(e)[:40]}", 0.0))
            finally:
                if session is not None:
                    session.close()

        # Per-query: where each query spends its time.
        print(f"{'Query':<8} {'ExecSelf':>12}   {'Dominant operator':<32} {'Share':>7}")
        print("-" * 70)
        for query_num, exec_ms, top_name, top_share in per_query_rows:
            print(f"{query_num:<8} {exec_ms:>9.2f}ms   {top_name:<32} {top_share:>6.1f}%")

        # Suite-wide: where the whole battery spends its time.
        suite_total = sum(suite_self.values()) or 1
        print(f"\n{'=' * 80}")
        print("SUITE-WIDE OPERATOR SELF-TIME (sum across all queries)")
        print(f"{'=' * 80}\n")
        print(f"{'Operator':<34} {'Self time':>12} {'Share':>8}")
        print("-" * 56)
        for name, t in sorted(suite_self.items(), key=lambda x: -x[1]):
            print(f"{name:<34} {t / 1e6:>9.2f}ms {100.0 * t / suite_total:>6.1f}%")
        print("-" * 56)
        print(f"{'TOTAL operator self-time':<34} {suite_total / 1e6:>9.2f}ms")
        print(
            f"\n{'Planning (total)':<34} {suite_plan_ns / 1e6:>9.2f}ms"
            f"\n{'Execution (total, traced)':<34} {suite_exec_ns / 1e6:>9.2f}ms"
        )

        # Sub-phase breakdown within Grouped Aggregate (Hashed) — where suite_self
        # above only shows it as one number. hash_s = key hashing (Pass A), probe_s
        # = hash-table find_or_insert + lane growth (Pass B), apply_s = per-aggregate-
        # function state update (Pass C). See groupby_tel.hpp.
        gb_total = sum(suite_gb_phase.values()) or 1
        print(f"\n{'=' * 80}")
        print("GROUPED AGGREGATE PHASE BREAKDOWN (hash / probe / apply)")
        print(f"{'=' * 80}\n")
        print(f"{'Phase':<20} {'Time':>12} {'Share':>8}")
        print("-" * 42)
        gb_labels = {"hash_s": "Hash keys (A)", "probe_s": "Probe/insert (B)", "apply_s": "Apply aggs (C)"}
        for phase, seconds in sorted(suite_gb_phase.items(), key=lambda x: -x[1]):
            print(f"{gb_labels.get(phase, phase):<20} {seconds * 1000:>9.2f}ms {100.0 * seconds / gb_total:>6.1f}%")
        print("-" * 42)
        print(f"{'TOTAL':<20} {gb_total * 1000:>9.2f}ms")

        # Sub-phase breakdown within Parquet Read's decode step — already computed by
        # the existing rugo_tel accumulators (rugo/src/parquet/telemetry.hpp), just
        # not previously surfaced anywhere.
        pq_total = sum(suite_pq_phase.values()) or 1
        print(f"\n{'=' * 80}")
        print("PARQUET READ DECODE PHASE BREAKDOWN")
        print(f"{'=' * 80}\n")
        print(f"{'Phase':<20} {'Time':>12} {'Share':>8}")
        print("-" * 42)
        for phase, seconds in sorted(suite_pq_phase.items(), key=lambda x: -x[1]):
            print(f"{phase:<20} {seconds * 1000:>9.2f}ms {100.0 * seconds / pq_total:>6.1f}%")
        print("-" * 42)
        print(f"{'TOTAL':<20} {pq_total * 1000:>9.2f}ms")

    if failed > 0:
        print("\n\033[38;2;139;233;253m\033[3mFAILURES\033[0m")
        for statement, err in failures:
            print(err)

    # Headline total: the sum of each query's BEST (minimum) time. This is OUR
    # metric, not the published ClickBench one — ClickBench normalises per query
    # against the best system and has cold/hot semantics this runner does not
    # reproduce. Never compare this number to a ×N figure from the public chart.
    #
    # Queries that FAILED contribute nothing, so a suite with failures has a
    # smaller total than a working one. The failure count below is part of the
    # headline, not a footnote to it.
    summary = f"\n\033[38;2;139;233;253m\033[3mSUM OF MINIMUMS\033[0m  {sum_min_ms / 1000:.2f}s ({sum_min_ms:.0f}ms) over {passed}/{len(STATEMENTS)} queries"
    if failed > 0:
        summary += f"\n  \033[0;31m{failed} queries failed and contribute 0ms — this total is not comparable to a clean run\033[0m"
    if sum_base_min_ms > 0:
        summary += (
            f"\n  vs {baseline_name} {sum_base_min_ms / 1000:.2f}s  "
            f"{format_ratio(sum_min_ms, sum_base_min_ms)}  (orientation only)"
        )
    summary += f"\n  network: {network}"
    print(summary)
    check_network_path_unchanged(network)

    if args.json:
        payload = {
            "provenance": provenance,
            "cold_start_ms": cold_time_ms,
            "unstable_spread_threshold": UNSTABLE_SPREAD,
            "queries": [
                {
                    "query": f"Q{index:02d}",
                    "times_ms": timings[index],
                    "failed": index in dead,
                }
                for index in range(len(STATEMENTS))
            ],
            "sum_of_minimums_ms": sum_min_ms,
            "passed": passed,
            "failed": failed,
        }
        with open(args.json, "w") as results_file:
            json.dump(payload, results_file, indent=2)
        print(f"\nresults written to {args.json}")

    print(
        f"\n\033[38;2;139;233;253m\033[3mCOMPLETE\033[0m ({((time.monotonic_ns() - start_suite) / 1e9):.2f} seconds wall)\n"
        f"  \033[38;2;26;185;67m{passed} passed ({(passed * 100) // (passed + failed)}%)\033[0m\n"
        f"  \033[38;2;255;121;198m{failed} failed\033[0m"
    )
