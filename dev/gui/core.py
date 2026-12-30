"""
Run SQL on the engine in this process, and remember what was run.

`testdata.*` and `scratch.*` are read from this checkout; every other workspace is
read from the live catalog and its storage. The engine is imported on first use, so
looking through history or benchmark runs does not pay for loading it.
"""

import datetime
import functools
import getpass
import os
import re
import sqlite3
import sys
import time
from contextlib import closing

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
HISTORY = os.path.expanduser("~/.opteryx/gui-history.db")
MAX_ROWS = 1000
# Taken before the engine adds `.env` to it, so a benchmark started here gets what `make`
# would have had in the terminal.
ENVIRONMENT = dict(os.environ)
LOCAL_WORKSPACES = ("testdata", "scratch")


class NeedsConfirmation(Exception):
    """The SQL does more than read, and nobody has agreed to that yet."""


@functools.cache
def engine():
    """The engine, with its data sources bound."""
    # Relative dataset paths and `.env` are both looked up from the working directory.
    os.chdir(REPO)
    # Spill off, as the Makefile's BENCH_ENV has it, so timings compare with benchmark runs.
    os.environ["KVSTORE_LOCATION"] = ""
    sys.path.insert(1, REPO)
    sys.path.insert(1, os.path.join(REPO, "..", "opteryx-catalog"))
    import opteryx
    from opteryx.connectors import DiskConnector
    from opteryx.connectors import OpteryxConnector
    from opteryx_catalog import OpteryxCatalog

    for workspace in LOCAL_WORKSPACES:
        opteryx.register_workspace(workspace, DiskConnector)
    opteryx.set_default_connector(
        OpteryxConnector,
        catalog=OpteryxCatalog,
        firestore_project=os.environ["GCP_PROJECT_ID"],
        firestore_database=os.environ["FIRESTORE_DATABASE"],
        gcs_bucket=os.environ["GCS_BUCKET"],
    )
    # Otherwise the first query's time includes importing the planner and execution modules.
    opteryx.preload()
    return opteryx


def changes(sql):
    """The first word of the first statement that does more than read, or None."""
    opteryx = engine()
    from opteryx.utils.sql import split_sql_statements

    for statement in split_sql_statements(sql):
        text = statement.text
        kind = opteryx.analyze_query(text)
        if kind["query_type"] == "Explain":
            text = re.sub(r"^\s*EXPLAIN\s+(ANALYZE\s+)?", "", text, flags=re.IGNORECASE)
            kind = opteryx.analyze_query(text)
        # SET lasts for the session, and every run here is a new one.
        reads = kind["is_read"] or kind["query_type"] == "Set" or kind["query_type"].startswith("Show")
        if not reads:
            word = re.search(r"[A-Za-z]+", re.sub(r"/\*.*?\*/|--[^\n]*", " ", text, flags=re.DOTALL))
            return word.group().upper()
    return None


def run(sql, source, confirmed=False, on_start=None):
    """Run `sql`, record it in history, and return what happened.

    Reading stops at MAX_ROWS. A statement that changes something is always run to its
    end, however many rows it returns. `on_start` is given the session, for cancelling.
    """
    opteryx = engine()
    from opteryx.constants import ResultType
    from opteryx.exceptions import QueryCancelledError
    from opteryx.utils.display import format_interval

    result = {"sql": sql, "status": "failed", "columns": [], "rows": [], "more": False}
    result |= {"affected": None, "error": None, "position": None, "ms": None}
    run_id = None
    session = opteryx.session(user=getpass.getuser())
    start = time.monotonic()
    try:
        change = changes(sql)
        if change and not confirmed:
            raise NeedsConfirmation(change)
        run_id = _record_start(sql, source)
        if on_start:
            on_start(session)
        start = time.monotonic()
        morsels = session.execute_to_morsels(sql, max_size=MAX_ROWS + 1)
        for morsel in morsels:
            if len(result["rows"]) > MAX_ROWS or morsel.num_rows == 0:
                continue
            columns = []
            for name in morsel.column_names:
                vector = morsel.column(name)
                values = vector.to_pylist()
                if vector.type_name == "INTERVAL":
                    values = [None if v is None else format_interval(v) for v in values]
                columns.append(values)
            result["rows"].extend(zip(*columns))
            if len(result["rows"]) > MAX_ROWS and not change:
                morsels.close()
                break
        result["ms"] = (time.monotonic() - start) * 1000
        result["status"] = "ok"
        if session.result_type == ResultType.NON_TABULAR:
            result["affected"] = session.rowcount or 0
        else:
            types = [str(column.column_type) for column in session._schema.columns]
            result["columns"] = list(zip(session.column_names, types))
        result["more"] = len(result["rows"]) > MAX_ROWS
        del result["rows"][MAX_ROWS:]
    except NeedsConfirmation:
        raise
    except (QueryCancelledError, KeyboardInterrupt):
        result |= {"status": "stopped", "columns": [], "rows": []}
    except Exception as error:
        result |= {"error": str(error), "position": getattr(error, "position", None)}
        result |= {"columns": [], "rows": []}
    finally:
        session.close()
    if result["ms"] is None:
        result["ms"] = (time.monotonic() - start) * 1000
    # SQL the parser refused was never started, but it was still something you tried.
    run_id = run_id or _record_start(sql, source)
    _record_end(run_id, result)
    return result


def _history():
    os.makedirs(os.path.dirname(HISTORY), exist_ok=True)
    db = sqlite3.connect(HISTORY)
    db.row_factory = sqlite3.Row
    db.execute(
        "CREATE TABLE IF NOT EXISTS runs (id INTEGER PRIMARY KEY, sql TEXT NOT NULL, "
        "started TEXT NOT NULL, source TEXT NOT NULL, status TEXT NOT NULL, ms REAL, "
        "row_count INTEGER, more INTEGER, error TEXT)"
    )
    return closing(db)


def _record_start(sql, source):
    now = datetime.datetime.now(datetime.timezone.utc).isoformat()
    with _history() as db, db:
        return db.execute(
            "INSERT INTO runs (sql, started, source, status) VALUES (?, ?, ?, 'running')",
            (sql, now, source),
        ).lastrowid


def _record_end(run_id, result):
    count = len(result["rows"]) if result["affected"] is None else result["affected"]
    with _history() as db, db:
        db.execute(
            "UPDATE runs SET status = ?, ms = ?, row_count = ?, more = ?, error = ? WHERE id = ?",
            (result["status"], result["ms"], count, result["more"], result["error"], run_id),
        )


def past(text="", limit=200):
    """The latest run of each distinct piece of SQL containing `text`, newest first."""
    with _history() as db:
        # With a lone MAX(), sqlite takes the other columns from the row that holds it.
        rows = db.execute(
            "SELECT MAX(id) AS id, sql, started, source, status, ms, row_count, more, "
            "COUNT(*) AS times FROM runs WHERE instr(lower(sql), lower(?)) "
            "GROUP BY sql ORDER BY id DESC LIMIT ?",
            (text, limit),
        ).fetchall()
    entries = []
    for row in rows:
        entry = dict(row)
        entry["day"], entry["at"] = when(datetime.datetime.fromisoformat(row["started"]))
        entry["outcome"] = _outcome(row)
        entries.append(entry)
    return entries


def past_sql(run_id):
    with _history() as db:
        row = db.execute("SELECT sql FROM runs WHERE id = ?", (run_id,)).fetchone()
    if row is None:
        raise LookupError(f"There is no query number {run_id} in the history.")
    return row["sql"]


def _outcome(row):
    if row["status"] == "ok":
        return f"{count(row['row_count'], 'row', row['more'])}, {duration(row['ms'])}"
    return {"failed": "Failed", "stopped": "Stopped", "running": "Did not finish"}[row["status"]]


def count(number, noun, more=False):
    return f"{number:,}{'+' if more else ''} {noun}{'' if number == 1 else 's'}"


def duration(ms):
    return f"{ms:,.1f} ms" if ms < 10 else f"{ms:,.0f} ms"


def when(moment):
    """(day, time) of an aware datetime, as this machine's clock has it."""
    local = moment.astimezone()
    today = datetime.date.today()
    days = (today - local.date()).days
    if days in (0, 1):
        day = ("Today", "Yesterday")[days]
    else:
        day = f"{local.day} {local:%B}" + ("" if local.year == today.year else f" {local.year}")
    return day, f"{local:%H:%M}"
