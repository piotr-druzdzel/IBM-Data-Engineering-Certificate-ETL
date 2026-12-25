"""The whole program: from the command line to the database, the result files and the exit code."""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import replace
from pathlib import Path

import httpx
import pytest

from largest_banks import cli
from largest_banks.results import read_results
from largest_banks.settings import Settings
from world import PAGES, FakeWeb, sha256

Run = Callable[[Settings], int]


@pytest.fixture
def run(web: FakeWeb, tmp_path: Path) -> Run:
    """`largest-banks run` in an empty folder, against the fake web."""
    folders = ["--data", str(tmp_path / "data"), "--results", str(tmp_path / "results")]
    return lambda settings: cli.main(["run", *folders], settings=settings, client=web.new_client())


def query(folder: Path, sql: str) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(folder / "data" / "largest_banks.db")) as connection:
        return connection.execute(sql).fetchall()


def result_files(folder: Path) -> list[bytes]:
    return [path.read_bytes() for path in sorted((folder / "results").iterdir())]


def test_a_good_run(
    run: Run, settings: Settings, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert run(settings) == 0
    table, answers = read_results(tmp_path / "results")
    leaders = [row["bank"] for row in table if row["rank"] == 1]
    assert leaders == ["Birch Bank", "Birch Bank", "Alder Bank"]
    assert len(answers["lists"]) == 3
    assert answers["own_reports"][0]["highest_percent"] == 0.012  # three decimals of 0.0115...
    assert query(tmp_path, "SELECT run, status, message FROM run") == [(1, "ok", None)]
    assert query(tmp_path, "SELECT rows FROM run_rows WHERE table_name = 'position'") == [(9,)]
    lines = capsys.readouterr().err.splitlines()
    events = [line.split(" event=")[1].split()[0] for line in lines]
    assert events == ["run_started", "extracted", "extracted", "checked", "loaded", "run_finished"]


def test_a_second_run_changes_nothing_and_needs_no_network(
    run: Run, settings: Settings, web: FakeWeb, tmp_path: Path
) -> None:
    assert run(settings) == 0
    first = result_files(tmp_path)
    assert run(settings) == 0
    assert result_files(tmp_path) == first
    assert len(web.requests) == 2


@pytest.mark.parametrize(
    ("old", "new", "reason"),
    [
        ("! Bank name", "! Owner", "no 'bank' column"),
        ("1,500.00", "15.00", "Dogwood Bank: implausible total of 15.0"),
        ("2,600.00", "2,500.00", "alder has 2,500.00 but reported 2,599.70 for 2003-12-31"),
    ],
)
def test_a_bad_list_is_refused_and_the_last_good_state_stays(
    old: str,
    new: str,
    reason: str,
    run: Run,
    settings: Settings,
    web: FakeWeb,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert run(settings) == 0
    before = result_files(tmp_path)

    web.pages[999] = PAGES[103].replace(old, new)
    bad = replace(settings.lists[2], revision=999, sha256=sha256(web.pages[999]))
    assert run(replace(settings, lists=(*settings.lists[:2], bad))) == 4

    assert result_files(tmp_path) == before
    assert query(tmp_path, "SELECT revision FROM bank_list") == [(101,), (102,), (103,)]
    [_, (status, message)] = query(tmp_path, "SELECT status, message FROM run")
    assert status == "failed"
    assert str(message).startswith("revision 999: ")
    assert reason in str(message)
    assert f'event=run_failed run=2 reason="{message}"' in capsys.readouterr().err


def test_a_source_that_is_gone(run: Run, settings: Settings, web: FakeWeb, tmp_path: Path) -> None:
    web.trouble = [httpx.Response(404)]
    assert run(settings) == 3
    assert not (tmp_path / "results").exists()
    [(status, message)] = query(tmp_path, "SELECT status, message FROM run")
    assert status == "failed"
    assert "HTTP 404" in str(message)


def test_a_bug_is_not_hidden(
    run: Run, settings: Settings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("largest_banks.pipeline.to_positions", lambda *_: 1 / 0)
    with pytest.raises(ZeroDivisionError):
        run(settings)
    assert query(tmp_path, "SELECT status, message FROM run") == [("failed", "division by zero")]


def test_wrong_usage() -> None:
    with pytest.raises(SystemExit) as end:
        cli.main(["fly"])
    assert end.value.code == 2
