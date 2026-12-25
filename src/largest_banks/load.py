"""Load: the clean tables go into SQLite in one transaction, and every run is logged.

Each run replaces all rows. The sources are small and pinned, so this is the simplest load
that can be repeated: a second run gives the same tables, and a list that is no longer in the
settings disappears. If anything fails, the tables stay as the last good run left them.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path

SCHEMA = files("largest_banks") / "sql" / "schema.sql"

# Table name -> rows. A table comes after the tables that it refers to.
Tables = Mapping[str, Sequence[tuple[object, ...]]]


def connect(database: Path) -> sqlite3.Connection:
    database.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(database)
    connection.executescript(SCHEMA.read_text(encoding="utf-8"))
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def start_run(connection: sqlite3.Connection) -> int:
    with connection:
        cursor = connection.execute(
            "INSERT INTO run (started_at, status) VALUES (?, 'running')", (_now(),)
        )
    return int(cursor.lastrowid or 0)


def replace_tables(connection: sqlite3.Connection, run: int, tables: Tables) -> dict[str, int]:
    """Swap the content of all tables and close the run, in one transaction."""
    counts = {name: len(rows) for name, rows in tables.items()}
    with connection:
        for name in reversed(list(tables)):
            connection.execute(f"DELETE FROM {name}")  # noqa: S608 - names come from our code
        for name, rows in tables.items():
            if rows:
                marks = ", ".join("?" * len(rows[0]))
                connection.executemany(f"INSERT INTO {name} VALUES ({marks})", rows)  # noqa: S608
        connection.executemany(
            "INSERT INTO run_rows VALUES (?, ?, ?)", [(run, *item) for item in counts.items()]
        )
        _finish(connection, run, "ok", None)
    return counts


def fail_run(connection: sqlite3.Connection, run: int, message: str) -> None:
    with connection:
        _finish(connection, run, "failed", message)


def _finish(connection: sqlite3.Connection, run: int, status: str, message: str | None) -> None:
    connection.execute(
        "UPDATE run SET finished_at = ?, status = ?, message = ? WHERE run = ?",
        (_now(), status, message, run),
    )


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")
