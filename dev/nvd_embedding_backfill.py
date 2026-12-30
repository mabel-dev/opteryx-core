"""Fill the missing Qwen3 vectors in public.security.nvd_vulnerabilities, in slices.

    python dev/nvd_embedding_backfill.py                       # plan only: counts and slices
    python dev/nvd_embedding_backfill.py --measure 500         # embed 500 texts, write nothing
    python dev/nvd_embedding_backfill.py --run --as <user>     # WRITES to the live table
    python dev/nvd_embedding_backfill.py --run --as <user> --limit 100    # only 100 rows

Needs OPTERYX_QWEN3_MODEL_DIR (not for the plan) and a Google login that can write the catalog
and gs://opteryx_data. Newest CVEs go first. Each slice is one UPDATE and one commit, and takes
only rows with no vector, so a stopped run is resumed by starting it again. Slices hold equal
amounts of text, not rows, because that is what the time goes on: about 10 minutes each on the M6.

The hourly merge stays on: it commits about 9 minutes past the hour, so slices only start from :12
to :55. If a merge is late, or a compaction runs, while a slice is embedding, the slice is refused
before it commits and run again. opteryx-catalog 0.4.226 does not refuse a late merge itself, and
would leave those CVEs in the table twice. Any other commit in that time stops the run.
"""

import argparse
import os
import sys
import time
from unittest import mock

sys.path.insert(1, os.path.join(sys.path[0], ".."))

import opteryx
from opteryx.connectors import OpteryxConnector
from opteryx.exceptions import ConcurrentModificationError

WORKSPACE = "public"
DATASET = "security.nvd_vulnerabilities"
TABLE = f"{WORKSPACE}.{DATASET}"
ATTEMPTS = 3
RERUN_AFTER = {"compact", "merge"}  # the platform's own commits
START_FROM, START_UNTIL = 12, 55  # minutes past the hour; a slice takes about 10
SLICE_CHARACTERS = 3_400_000  # 10 minutes at the M6's measured 5,600 characters/s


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


def plan_slices(table: str, size: int, limit: int = None) -> list:
    """(first cve_id, last cve_id, rows) for the first `limit` rows with no vector, newest first.
    A slice closes once it holds `size` characters of description."""
    slices, ids, characters = [], [], 0
    for cve_id, length in rows(
        f"SELECT cve_id, LENGTH(description) FROM {table} WHERE description_embedding IS NULL "
        "AND description IS NOT NULL AND description <> '' ORDER BY cve_id DESC"
    )[:limit]:
        ids.append(cve_id)
        characters += length
        if characters >= size:
            slices.append((ids[-1], ids[0], len(ids)))
            ids, characters = [], 0
    if ids:
        slices.append((ids[-1], ids[0], len(ids)))
    return slices


def fill_slice(table: str, first: str, last: str, user: str) -> int:
    session = opteryx.session(user=user)
    for _ in session.execute_to_morsels(
        f"UPDATE {table} SET description = description "
        f"WHERE cve_id BETWEEN '{first}' AND '{last}' AND description_embedding IS NULL"
    ):
        pass
    return session.rowcount


def commits_since(dataset, snapshot_id) -> list:
    """The operations committed after `snapshot_id`, newest first."""
    operations = []
    snapshot = dataset.snapshot(None)
    while snapshot.snapshot_id != snapshot_id:
        operations.append(snapshot.operation_type)
        snapshot = dataset.snapshot(snapshot.parent_snapshot_id)
    return operations


def wait_for_the_merge(now=time.time, sleep=time.sleep) -> None:
    """Return when a slice can start without meeting the hourly merge."""
    minute = now() % 3600 / 60
    if minute < START_FROM:
        sleep((START_FROM - minute) * 60)
    elif minute >= START_UNTIL:
        sleep((60 + START_FROM - minute) * 60)


def fill_unless_merged(table: str, first: str, last: str, user: str, landed) -> int:
    """`fill_slice`, refused at its commit if `landed()` names anything but a compaction."""
    commit = OpteryxConnector.merge_commit

    def checked(self, relation_name, *args, **kwargs):
        if set(landed()) - {"compact"}:
            raise ConcurrentModificationError(relation_name)
        return commit(self, relation_name, *args, **kwargs)

    with mock.patch.object(OpteryxConnector, "merge_commit", checked):
        return fill_slice(table, first, last, user)


def run(table: str, slices: list, user: str, load, wait) -> None:
    """`load()` is the table's catalog entry as it is now; `wait()` returns when a slice may
    start."""
    started = time.time()
    for number, (first, last, _) in enumerate(slices, 1):
        for attempt in range(1, ATTEMPTS + 1):
            wait()
            before = load().snapshot(None).snapshot_id
            total, distinct, vectors = counts(table)
            if total != distinct:
                raise SystemExit(f"STOPPED: {table} has {total - distinct} duplicate CVE rows")
            try:
                filled = fill_unless_merged(
                    table, first, last, user, lambda before=before: commits_since(load(), before)
                )
                break
            # opteryx-catalog up to 0.4.226 says "file(s) not in the current manifest" with a
            # ValueError.
            except (ConcurrentModificationError, ValueError) as err:
                landed = set(commits_since(load(), before))
                if attempt == ATTEMPTS or not landed or landed - RERUN_AFTER:
                    raise
                print(f"  {first}..{last} attempt {attempt} lost to {landed}: {err}", flush=True)
        landed = [op for op in commits_since(load(), before) if op != "compact"]
        rows_now, distinct_now, vectors_now = counts(table)
        if (
            landed != ["update"]
            or not rows_now == distinct_now == total
            or vectors_now != vectors + filled
        ):
            raise SystemExit(
                f"STOPPED after {first}..{last}: commits {landed} (expected one update), "
                f"{rows_now} rows / {distinct_now} CVEs (expected {total}), {vectors_now} vectors "
                f"(expected {vectors} + {filled}). Check the table before running again."
            )
        left = (time.time() - started) / number * (len(slices) - number)
        print(
            f"{time.strftime('%H:%M')} {number}/{len(slices)} {first}..{last} {filled} rows; "
            f"{vectors_now}/{rows_now} filled ({vectors_now / rows_now:.1%}); "
            f"{left / 3600:.1f} h left",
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
    parser.add_argument(
        "--slice", type=int, default=SLICE_CHARACTERS, help="characters of text per UPDATE"
    )
    parser.add_argument("--limit", type=int, help="stop after this many rows")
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
    slices = plan_slices(TABLE, args.slice, args.limit)
    todo = sum(n for _, _, n in slices)
    print(f"{TABLE}: {total} rows, {distinct} CVEs, {filled} filled ({filled / total:.1%})")
    print(f"{todo} rows to fill in {len(slices)} slices of about {args.slice} characters")

    if args.measure:
        measure(TABLE, args.measure, todo)
    if not args.run:
        return

    run(TABLE, slices, args.user, lambda: catalog.load_dataset(DATASET), wait_for_the_merge)


if __name__ == "__main__":
    main()
