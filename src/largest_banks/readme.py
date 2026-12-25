"""The tables of the README, written from the result files.

Each one sits between `<!-- BEGIN generated:name -->` and `<!-- END generated:name -->`. The
prose is written by hand; `tests/test_readme.py` compares its numbers with the results.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from pathlib import Path

from largest_banks.results import SQL, Rows, read_results


def render(readme: str, results: Path) -> str:
    """The README with every generated part filled in again."""
    _, answers = read_results(results)
    parts = {
        "growth": growth(answers["growth"]),
        "constant_rates_sql": _sql("constant_rates"),
        "own_reports": own_reports(answers["own_reports"]),
        "lists": lists(answers["lists"]),
    }
    for name, content in parts.items():
        begin, end = f"<!-- BEGIN generated:{name} -->", f"<!-- END generated:{name} -->"
        before, found, rest = readme.partition(begin)
        _, closed, after = rest.partition(end)
        if not (found and closed):
            raise ValueError(f"the README has no part {name!r}")
        readme = f"{before}{begin}\n{content}\n{end}{after}"
    return readme


def growth(rows: Rows) -> str:
    """The largest bank for each currency. The rows are sorted by rank."""
    largest: dict[str, tuple[str, ...]] = {}
    for row in rows:
        usd, own = (f"{row[f'growth_{unit}_percent']:+.0f}%" for unit in ("usd", "own"))
        largest.setdefault(row["currency"], (row["name"], row["currency"], usd, own))
    header = ("Bank", "Reports in", "Growth in dollars", "Growth in its own currency")
    return _table(header, largest.values())


def own_reports(rows: Rows) -> str:
    body = []
    for row in rows:
        # Adding 0.0 turns "-0.0" into "0.0".
        ends = (round(row[f"{end}_percent"], 1) + 0.0 for end in ("lowest", "highest"))
        span = " to ".join(dict.fromkeys(f"{end:.1f}%" for end in ends))
        body.append((row["name"], row["currency"], str(row["lists"]), span))
    return _table(("Bank", "Reports in", "Lists", "List compared with the bank's report"), body)


def lists(rows: Rows) -> str:
    url = "https://en.wikipedia.org/w/index.php?oldid="
    return _table(
        ("Balance sheets of", "Published by", "Revision of the article", "Saved on"),
        [
            (
                row["balance_sheet_date"],
                row["source"],
                f"[{row['revision']}]({url}{row['revision']})",
                row["saved"],
            )
            for row in rows
        ],
    )


def _sql(question: str) -> str:
    text = (SQL / f"{question}.sql").read_text(encoding="utf-8")
    return f"```sql\n{text.strip()}\n```"


def _table(header: tuple[str, ...], rows: Iterable[tuple[str, ...]]) -> str:
    numbers = re.compile(r"[-+]?\d[\d.]*%?( to .*)?")
    body = list(rows)
    align = ["---:" if numbers.fullmatch(cell) else "---" for cell in body[0]]
    return "\n".join(f"| {' | '.join(cells)} |" for cells in (header, align, *body))
