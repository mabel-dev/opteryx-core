"""Build `iceberg.clickbench.hits` for `make clickbench-iceberg`.

Runs the ClickBench `opteryx-iceberg` entry's own create.sql and insert.sql (its
workspace `lake` renamed to the local `iceberg`, its `hits` source to the upstream
split scratch.hits), so the local table is written exactly as the submitted entry
writes it. The catalog is pyiceberg's SQL catalog on sqlite and the files are local;
see tests/performance/_common.py. The build fails, and removes its directory,
unless the table's row count matches the source's.
"""

import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
sys.path.insert(1, REPO)
sys.path.insert(1, os.path.join(REPO, "tests", "performance"))

import _common  # noqa: E402

FINAL = _common.LOCAL_ICEBERG_DIR
ENTRY = os.path.join(HERE, "opteryx-iceberg")


def entry_sql(name: str) -> str:
    with open(os.path.join(ENTRY, name)) as handle:
        sql = handle.read()
    if sql.count("lake.clickbench.hits") != 1:
        raise ValueError(f"{name}: expected exactly one `lake.clickbench.hits`")
    sql = sql.replace("lake.clickbench.hits", "iceberg.clickbench.hits")
    if name == "insert.sql":
        if sql.count("\nFROM hits\n") != 1:
            raise ValueError("insert.sql: expected exactly one `FROM hits` line")
        sql = sql.replace("\nFROM hits\n", "\nFROM scratch.hits\n")
    return sql


def run(sql: str) -> list:
    import opteryx

    session = opteryx.session()
    morsels = [m for m in session.execute_to_morsels(sql) if m.num_rows]
    session.close()
    return morsels


def count(relation: str) -> int:
    (morsel,) = run(f"SELECT COUNT(*) FROM {relation}")
    return morsel.column(morsel.column_names[0]).to_pylist()[0]


if __name__ == "__main__":
    # Built in place, not under a temp name renamed at the end: the catalog and the
    # Iceberg metadata hold absolute file:// locations, so the tree cannot move. A
    # failed build removes it; the Makefile's stamp marks a finished one.
    if os.path.exists(FINAL):
        raise FileExistsError(f"{FINAL} exists - remove it (and its stamp) to rebuild")
    os.makedirs(os.path.join(FINAL, "warehouse"))
    try:
        from pyiceberg.catalog import load_catalog

        _common._add_iceberg_siblings()
        load_catalog(
            _common.LOCAL_ICEBERG_WORKSPACE, type="sql", **_common.local_iceberg_properties()
        ).create_namespace_if_not_exists("clickbench")

        import opteryx  # noqa: F401  (loads .env before the workspace binds)

        _common.register_local_iceberg_workspace()
        run(entry_sql("create.sql"))
        run(entry_sql("insert.sql"))

        source, table = count("scratch.hits"), count("iceberg.clickbench.hits")
        if source != table:
            raise RuntimeError(f"row count mismatch: scratch.hits {source}, iceberg {table}")
        print(f"built iceberg.clickbench.hits: {table} rows in {FINAL}")
    except BaseException:
        shutil.rmtree(FINAL, ignore_errors=True)
        raise
