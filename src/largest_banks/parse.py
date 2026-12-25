"""Parse: text in, typed values out. Nothing here touches the network or the disk.

The page is read as wikitext, the source that its editors write, with a real wikitext parser.
Its layout changed over the years: rank marks, notes, an extra column, links in the header.
Columns are therefore found by their header, and what does not fit is an error, not a guess.
"""

from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass
from datetime import date

import mwparserfromhell
from mwparserfromhell.nodes import Tag
from mwparserfromhell.wikicode import Wikicode

from largest_banks.errors import CheckFailed

COLUMNS = {"rank": r"rank", "bank": r"bank( name)?", "assets": r"total assets.*"}
UNIT = r".*\(US\$ billion\)"
NUMBER = r"\d+(\.\d+)?|\d{1,3}(,\d{3})+(\.\d+)?"


class LayoutError(CheckFailed):
    """The text does not have the layout that the parser knows."""


@dataclass(frozen=True)
class Entry:
    rank: int
    page_name: str  # the article to which the bank's name is linked
    assets_usd_bn: float


@dataclass(frozen=True)
class Table:
    assets_header: str
    entries: tuple[Entry, ...]


def read_table(wikitext: str, section: str, depth: int) -> Table:
    """The first `depth` places of the ranking in one section of the page."""
    header_row, *rows = _rows(_first_table(wikitext, section))
    header = [_text(cell) for cell in header_row]
    rank, bank, assets = (_column(header, name) for name in COLUMNS)
    if not re.fullmatch(UNIT, header[assets], re.IGNORECASE):
        raise LayoutError(f"the figures are not in US$ billion, the column says {header[assets]!r}")
    entries = []
    for cells in rows[:depth]:
        if len(cells) != len(header):
            raise LayoutError(f"a row has {len(cells)} cells instead of {len(header)}")
        entries.append(
            Entry(int(_number(cells[rank])), _linked_article(cells[bank]), _number(cells[assets]))
        )
    return Table(header[assets], tuple(entries))


def _first_table(wikitext: str, section: str) -> Tag:
    page = mwparserfromhell.parse(re.sub(r"<br\s*/?>", " ", wikitext))
    sections = page.get_sections(matches=rf"^\s*{re.escape(section)}\s*$")
    if not sections:
        raise LayoutError(f"the page has no section {section!r}")
    tables = sections[0].filter_tags(matches=lambda tag: tag.tag == "table")
    if not tables:
        raise LayoutError(f"the section {section!r} has no table")
    return tables[0]


def _rows(table: Tag) -> list[list[Wikicode]]:
    """The cells of each row, header cells included. Empty rows are only markup."""
    rows = [
        [cell.contents for cell in _children(row, "th", "td")] for row in _children(table, "tr")
    ]
    if not any(rows):
        raise LayoutError("the table has no rows")
    return [row for row in rows if row]


def _children(tag: Tag, *names: str) -> list[Tag]:
    return tag.contents.filter_tags(recursive=False, matches=lambda child: child.tag in names)


def _column(header: list[str], name: str) -> int:
    for index, title in enumerate(header):
        if re.fullmatch(COLUMNS[name], title, re.IGNORECASE):
            return index
    raise LayoutError(f"no {name!r} column, the table has {header}")


def _text(cell: Wikicode) -> str:
    """What a reader sees in a cell: no templates, no references, links by their label."""
    return " ".join(str(cell.strip_code()).split())


def _number(cell: Wikicode) -> float:
    text = _text(cell)
    if not re.fullmatch(NUMBER, text):
        raise LayoutError(f"not a number: {text!r}")
    return float(text.replace(",", ""))


def _linked_article(cell: Wikicode) -> str:
    links = cell.filter_wikilinks()
    if not links:
        raise LayoutError(f"no link to a bank in {str(cell).strip()!r}")
    return str(links[0].title).strip()


def read_euro_rates(text: str) -> dict[date, dict[str, float]]:
    """Day -> currency -> units of the currency for one euro."""
    try:
        return {
            date.fromisoformat(row["Date"]): {
                currency: float(rate) for currency, rate in row.items() if _is_rate(rate)
            }
            for row in csv.DictReader(io.StringIO(text), restval="")
        }
    except (KeyError, ValueError) as error:
        raise LayoutError(f"unexpected content in the file of the ECB: {error!r}") from error


def _is_rate(value: str) -> bool:
    return re.fullmatch(r"\d+(\.\d+)?", value) is not None  # others are dates, "N/A" or empty
