"""Results: the questions in `sql/`, asked to the database, and the files with the answers."""

from __future__ import annotations

import csv
import io
import json
import sqlite3
from importlib.resources import files
from pathlib import Path
from typing import Any

from largest_banks.files import write_atomically

SQL = files("largest_banks") / "sql"
QUESTIONS = (
    "lists",
    "rank_changes",
    "regions",
    "growth",
    "constant_rates",
    "base_years",
    "exchange_rates",
    "own_reports",
    "page_drift",
    "page_changes",
)

Rows = list[dict[str, Any]]


def ask(connection: sqlite3.Connection, question: str) -> Rows:
    """The answer of one SQL file, one dictionary for each row."""
    cursor = connection.execute((SQL / f"{question}.sql").read_text(encoding="utf-8"))
    names = [column[0] for column in cursor.description]
    return [dict(zip(names, row, strict=True)) for row in cursor]


def read_results(folder: Path) -> tuple[Rows, dict[str, Rows]]:
    """The clean table and the answers, as written by `write_results`."""
    with (folder / "largest_banks.csv").open(encoding="utf-8", newline="") as file:
        table = [
            {**row, "year": int(row["year"]), "rank": int(row["rank"])}
            for row in csv.DictReader(file)
        ]
    answers: dict[str, Rows] = json.loads((folder / "results.json").read_text(encoding="utf-8"))
    return table, answers


def write_results(connection: sqlite3.Connection, folder: Path) -> None:
    table = ask(connection, "largest_banks")
    lines = io.StringIO()
    writer = csv.DictWriter(lines, fieldnames=list(table[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(table)
    write_atomically(folder / "largest_banks.csv", lines.getvalue())
    answers = {question: ask(connection, question) for question in QUESTIONS}
    write_atomically(folder / "results.json", _readable_json(answers))


def _readable_json(answers: dict[str, Rows]) -> str:
    """One line for each row, so that a changed number is one changed line in git."""
    blocks = []
    for question, rows in answers.items():
        lines = ",\n".join("    " + _json_line(row) for row in rows)
        blocks.append(f'  "{question}": [\n{lines}\n  ]')
    return "{\n" + ",\n".join(blocks) + "\n}\n"


def _json_line(row: dict[str, Any]) -> str:
    """Three decimals are enough for every table and chart."""
    rounded = {
        name: round(value, 3) + 0.0 if isinstance(value, float) else value  # + 0.0 removes "-0.0"
        for name, value in row.items()
    }
    return json.dumps(rounded, ensure_ascii=False)
