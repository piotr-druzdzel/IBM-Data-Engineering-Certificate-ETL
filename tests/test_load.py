"""The load: it can be repeated, it is all or nothing, and every run leaves a trace."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import closing
from pathlib import Path

import pytest

from largest_banks import load

BANKS = [("alder", "Alder Bank", "North", "USD"), ("birch", "Birch Bank", "South", "JPY")]
LISTS = [(2001, "2001-12-31", "Almanac", 101, "2002-05-01")]
POSITIONS = [(2001, 1, "alder", 2000.0, 2000.0), (2001, 2, "birch", 1000.0, 100_000.0)]
GOOD: load.Tables = {"bank": BANKS, "bank_list": LISTS, "position": POSITIONS}


@pytest.fixture
def connection(tmp_path: Path) -> Iterator[sqlite3.Connection]:
    with closing(load.connect(tmp_path / "new folder" / "banks.db")) as connection:
        yield connection


def rows(connection: sqlite3.Connection, table: str) -> list[tuple[object, ...]]:
    return connection.execute(f"SELECT * FROM {table}").fetchall()  # noqa: S608


def test_a_second_load_gives_the_same_tables(connection: sqlite3.Connection) -> None:
    for _ in range(2):
        counts = load.replace_tables(connection, load.start_run(connection), GOOD)
        assert counts == {"bank": 2, "bank_list": 1, "position": 2}
        assert {name: rows(connection, name) for name in GOOD} == GOOD
    assert [status for _, _, _, status, _ in rows(connection, "run")] == ["ok", "ok"]
    assert len(rows(connection, "run_rows")) == 2 * len(GOOD)


def test_what_is_no_longer_in_the_sources_disappears(connection: sqlite3.Connection) -> None:
    load.replace_tables(connection, load.start_run(connection), GOOD)
    smaller: load.Tables = {"bank": BANKS[:1], "bank_list": LISTS, "position": []}
    load.replace_tables(connection, load.start_run(connection), smaller)
    assert {name: rows(connection, name) for name in GOOD} == smaller


@pytest.mark.parametrize(
    "bad_position",
    [
        pytest.param((2001, 2, "elm", 1000.0, 1000.0), id="a bank that does not exist"),
        pytest.param((2001, 2, "alder", 1000.0, 1000.0), id="a bank that is listed twice"),
        pytest.param((2001, 2, "birch", -1.0, 1000.0), id="a negative total"),
        pytest.param((2001, 2, "birch", "many", 1000.0), id="text instead of a number"),
        pytest.param((2009, 2, "birch", 1000.0, 1000.0), id="a list that does not exist"),
    ],
)
def test_a_bad_row_leaves_the_last_good_tables(
    bad_position: tuple[object, ...], connection: sqlite3.Connection
) -> None:
    load.replace_tables(connection, load.start_run(connection), GOOD)
    run = load.start_run(connection)
    with pytest.raises(sqlite3.IntegrityError):
        load.replace_tables(connection, run, {**GOOD, "position": [POSITIONS[0], bad_position]})
    load.fail_run(connection, run, "a bad row")
    assert {name: rows(connection, name) for name in GOOD} == GOOD
    assert [(row[0], *row[3:]) for row in rows(connection, "run")] == [
        (1, "ok", None),
        (2, "failed", "a bad row"),
    ]
    assert len(rows(connection, "run_rows")) == len(GOOD)
