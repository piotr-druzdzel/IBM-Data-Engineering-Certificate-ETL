"""The parser: three layouts of the same table, and everything that it has to refuse."""

from __future__ import annotations

from dataclasses import astuple
from datetime import date

import pytest

from largest_banks.parse import LayoutError, read_euro_rates, read_table
from world import PAGES, RATES

SECTION = "By total assets"


@pytest.mark.parametrize(
    ("revision", "header", "entries"),
    [
        pytest.param(
            101,
            "Total assets (US$ billion)",
            [(1, "Birch Bank", 3000), (2, "Alder Bank", 2000), (3, "Cedar Bank", 1000)],
            id="whole numbers, and a note with a link next to a name",
        ),
        pytest.param(
            102,
            "Total assets (US$ billion)",
            [(1, "Birch Bank", 2500), (2, "Alder Holdings", 2200), (3, "Cedar Bank", 1100.5)],
            id="arrows next to the ranks, one more column, and a second table",
        ),
        pytest.param(
            103,
            "Total assets (2003) (US$ Billion)",
            [(1, "Alder Bank", 2600), (2, "Birch Bank", 2400), (3, "Dogwood Bank", 1500)],
            id="pictures before the table, and a link in the header",
        ),
    ],
)
def test_reads_each_layout(
    revision: int, header: str, entries: list[tuple[int, str, float]]
) -> None:
    table = read_table(PAGES[revision], SECTION, depth=3)
    assert table.assets_header == header
    assert [astuple(entry) for entry in table.entries] == entries


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("== By total assets ==", "== Largest banks ==", "no section 'By total assets'"),
        ("== By total assets ==", "== By total assets ==\n== By income ==", "has no table"),
        ("! Bank name", "! Owner", "no 'bank' column"),
        ("! Total assets", "! Market cap", "no 'assets' column"),
        ("Billion)", "Trillion)", "not in US$ billion"),
        ("2,600.00", "2.600.00", "not a number: '2.600.00'"),
        ("2,600.00", "26,00.00", "not a number: '26,00.00'"),
        ("2,600.00", "", "not a number: ''"),
        ("[[Alder Bank]]\n", "Alder Bank\n", "no link to a bank"),
        ("|2,400.00\n", "", "a row has 2 cells instead of 3"),
    ],
)
def test_refuses_what_it_does_not_know(old: str, new: str, message: str) -> None:
    assert old in PAGES[103]
    with pytest.raises(LayoutError) as failure:
        read_table(PAGES[103].replace(old, new), SECTION, depth=3)
    assert message in str(failure.value)


def test_refuses_an_empty_table() -> None:
    with pytest.raises(LayoutError, match="no rows"):
        read_table("== By total assets ==\n{| class='wikitable'\n|}", SECTION, depth=3)


def test_reads_the_rates_and_skips_the_gaps() -> None:
    rates = read_euro_rates(RATES)
    assert len(rates) == 4
    assert rates[date(2003, 12, 31)] == {"USD": 1.6, "JPY": 320.0, "GBP": 0.8}


@pytest.mark.parametrize("text", ["<html>\nSorry\n</html>", "Date,USD\n31 December 2003,1.6"])
def test_refuses_another_file(text: str) -> None:
    with pytest.raises(LayoutError, match="file of the ECB"):
        read_euro_rates(text)
