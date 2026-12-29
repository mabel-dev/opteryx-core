"""Fill the missing Qwen3 vectors in public.security.nvd_vulnerabilities, in slices.

    python dev/nvd_embedding_backfill.py                       # plan only: counts and slices
    python dev/nvd_embedding_backfill.py --measure 500         # embed 500 texts, write nothing
    python dev/nvd_embedding_backfill.py --run --as <user>     # WRITES to the live table

Needs OPTERYX_QWEN3_MODEL_DIR (not for the plan) and a Google login that can write the catalog
and gs://opteryx_data. Newest CVEs go first. Each slice is one UPDATE and one commit, and takes
only rows with no vector, so a stopped run is resumed by starting it again.

--run refuses to start until the hourly merge is suspended:

    ALTER TRIGGER task__security__nvd_vulnerabilities_merge ON public.security._nvd_updates SUSPEND

A MERGE that lands while a slice is embedding makes the engine refuse that slice, and its work is
lost. RESUME it afterwards: each hourly delta restages the last eight days, so the next one
catches up.
"""

import argparse
import os
import sys
import time

sys.path.insert(1, os.path.join(sys.path[0], ".."))

import opteryx
from opteryx.exceptions import ConcurrentModificationError

WORKSPACE = "public"
DATASET = "security.nvd_vulnerabilities"
STAGING = "security._nvd_updates"
TABLE = f"{WORKSPACE}.{DATASET}"
RETRIES = 3


def catalog_config() -> dict:
    from opteryx_catalog import OpteryxCatalog

    return {
        "catalog": OpteryxCatalog,
        "firestore_project": "mabeldev",
        "firestore_database": "catalogs",
        "gcs_bucket": "opteryx_data",
    }


def bind_live_catalog():
    """Route names to the live catalog as the worker does, and return that catalog."""
    from opteryx.connectors import OpteryxConnector
    from opteryx.connectors import Resolution
    from opteryx.connectors import set_workspace_resolver
    from opteryx.connectors import set_workspace_settings_resolver

    def resolve(_workspace):
        return Resolution(OpteryxConnector, catalog_config())

    set_workspace_resolver(resolve)
    set_workspace_settings_resolver(resolve)
    config = catalog_config()
    return config.pop("catalog")(WORKSPACE, **config)


def rows(sql: str) -> list:
    return [row for morsel in opteryx.session().execute_to_morsels(sql) for row in morsel]


def counts(table: str) -> tuple:
    """(rows, distinct CVEs, rows with a vector)"""
    return tuple(
        rows(
            f"SELECT COUNT(*), COUNT(DISTINCT cve_id), COUNT(description_embedding) FROM {table}"
        )[0]
    )


def plan_slices(table: str, size: int) -> list:
    """(first cve_id, last cve_id, rows) for the rows with no vector, newest first."""
    ids = [
        row[0]
        for row in rows(
            f"SELECT cve_id FROM {table} WHERE description_embedding IS NULL "
            "AND description IS NOT NULL AND description <> '' ORDER BY cve_id DESC"
        )
    ]
    return [
        (chunk[-1], chunk[0], len(chunk))
        for chunk in (ids[at : at + size] for at in range(0, len(ids), size))
    ]


def fill_slice(table: str, first: str, last: str, user: str) -> int:
    session = opteryx.session(user=user)
    for _ in session.execute_to_morsels(
        f"UPDATE {table} SET description = description "
        f"WHERE cve_id BETWEEN '{first}' AND '{last}' AND description_embedding IS NULL"
    ):
        pass
    return session.rowcount


def run(table: str, slices: list, user: str, head, guard) -> None:
    """`head()` is the table's (snapshot, parent snapshot); `guard()` raises if another writer
    may commit."""
    total, distinct, _ = counts(table)
    if total != distinct:
        raise SystemExit(f"{table} already has {total - distinct} duplicate CVE rows; not starting")
    started, done, todo = time.time(), 0, sum(n for _, _, n in slices)
    for first, last, size in slices:
        for attempt in range(1, RETRIES + 1):
            guard()
            before = head()[0]
            try:
                filled = fill_slice(table, first, last, user)
                break
            except ConcurrentModificationError as err:  # refused: nothing was written
                print(f"  {first}..{last} attempt {attempt} refused: {err}", flush=True)
                if attempt == RETRIES:
                    raise
        parent = head()[1]
        rows_now, distinct_now, vectors = counts(table)
        if parent != before or rows_now != distinct_now or rows_now != total or filled != size:
            raise SystemExit(
                f"STOPPED after {first}..{last}: parent {parent} (expected {before}), "
                f"{rows_now} rows / {distinct_now} CVEs (expected {total}), "
                f"filled {filled} (expected {size}). Check the table before running again."
            )
        done += size
        rate = done / (time.time() - started)
        print(
            f"{first}..{last} {filled} rows; {vectors}/{rows_now} filled "
            f"({vectors / rows_now:.1%}); {rate:.1f} rows/s, "
            f"{(todo - done) / rate / 3600:.1f} h left",
            flush=True,
        )


def measure(table: str, sample: int, todo: int) -> None:
    from opteryx.compiled.nanobind import qwen3_native

    texts = [
        row[0]
        for row in rows(
            f"SELECT description FROM {table} WHERE description_embedding IS NULL "
            f"AND description <> '' ORDER BY HASH(cve_id) LIMIT {sample}"
        )
    ]
    started = time.time()
    qwen3_native.embed_to_fp16_bytes(texts, False)
    rate = len(texts) / (time.time() - started)
    print(f"{len(texts)} texts at {rate:.1f} rows/s: {todo / rate / 3600:.1f} h for {todo} rows")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--slice", type=int, default=20_000, help="rows per UPDATE")
    parser.add_argument("--threads", type=int, help="CPU threads (default: every core)")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--measure", type=int, metavar="N", help="embed N texts, write nothing")
    mode.add_argument("--run", action="store_true", help="WRITE to the live table")
    parser.add_argument("--as", dest="user", help="who the commits are attributed to")
    args = parser.parse_args()
    if args.run and not args.user:
        parser.error("--run needs --as")

    catalog = bind_live_catalog()
    if args.run or args.measure:
        from opteryx.types.vectors.embedding_capability import load_qwen3_capability

        installed = load_qwen3_capability(threads=args.threads).identity
        pinned = catalog.load_dataset(DATASET).metadata.properties["embedding_identity"]
        if installed != pinned:
            raise SystemExit(f"model mismatch: installed {installed}, table pins {pinned}")

    total, distinct, filled = counts(TABLE)
    slices = plan_slices(TABLE, args.slice)
    todo = sum(n for _, _, n in slices)
    print(f"{TABLE}: {total} rows, {distinct} CVEs, {filled} filled ({filled / total:.1%})")
    print(f"{todo} rows to fill in {len(slices)} slices of up to {args.slice}")

    if args.measure:
        measure(TABLE, args.measure, todo)
    if not args.run:
        return

    def head():
        snapshot = catalog.load_dataset(DATASET).snapshot(None)
        return snapshot.snapshot_id, snapshot.parent_snapshot_id

    def guard():
        live = [t["name"] for t in catalog.list_triggers(STAGING) if not t["suspended-at-ms"]]
        if live:
            raise SystemExit(f"suspend {live} on {WORKSPACE}.{STAGING} first (see the docstring)")

    run(TABLE, slices, args.user, head, guard)


if __name__ == "__main__":
    main()
