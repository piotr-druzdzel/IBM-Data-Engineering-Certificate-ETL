"""The checks: a good list has no problems, and each kind of damage is named."""

from __future__ import annotations

from dataclasses import replace
from datetime import date

import pytest

from largest_banks.checks import control_problems, table_problems
from largest_banks.parse import read_table
from largest_banks.settings import Settings
from largest_banks.transform import to_positions
from world import PAGES

RATES = {"USD": 1.0, "JPY": 100.0, "EUR": 1.0}


@pytest.mark.parametrize("revision", sorted(PAGES))
def test_a_good_table_has_no_problems(revision: int, settings: Settings) -> None:
    table = read_table(PAGES[revision], settings.section, settings.depth)
    assert table_problems(table, settings) == []


@pytest.mark.parametrize(
    ("old", "new", "problem"),
    [
        ("|2\n", "|4\n", "the ranks should run from 1 to 3, but they are [1, 4, 3]"),
        ("2,400.00", "2,700.00", "rank 2 (2,700.0) is larger than rank 1 (2,600.0)"),
        ("[[Alder Bank]]\n|2", "[[Elm Bank]]\n|2", "unknown bank 'Elm Bank'"),
        ("[[Dogwood Bank]]", "[[Alder Holdings]]", "Alder Bank is listed 2 times"),
        ("1,500.00", "15.00", "Dogwood Bank: implausible total of 15.0"),
        ("2,600.00", "26,000.00", "Alder Bank: implausible total of 26,000.0"),
    ],
)
def test_names_the_problem(old: str, new: str, problem: str, settings: Settings) -> None:
    assert old in PAGES[103]
    table = read_table(PAGES[103].replace(old, new), settings.section, settings.depth)
    [found] = table_problems(table, settings)
    assert problem in found


def test_a_short_table_is_a_problem(settings: Settings) -> None:
    table = read_table(PAGES[103], settings.section, settings.depth)
    [found] = table_problems(table, replace(settings, depth=4))
    assert "from 1 to 4" in found


def test_control_banks_match_their_own_reports(settings: Settings) -> None:
    for bank_list in settings.lists:
        table = read_table(PAGES[bank_list.revision], settings.section, settings.depth)
        positions = to_positions(bank_list.year, table, settings.bank_by_page_name, RATES)
        assert control_problems(bank_list, positions, settings) == []


def test_a_wrong_date_does_not_pass(settings: Settings) -> None:
    """The figures of 2003 with the date of 2002: the control bank reported another total."""
    table = read_table(PAGES[103], settings.section, settings.depth)
    positions = to_positions(2003, table, settings.bank_by_page_name, RATES)
    wrong = replace(settings.lists[2], balance_sheet_date=date(2002, 12, 31))
    [problem] = control_problems(wrong, positions, settings)
    assert problem == "alder has 2,600.00 but reported 2,200.00 for 2002-12-31"


def test_a_list_without_a_control_bank_does_not_pass(settings: Settings) -> None:
    [problem] = control_problems(settings.lists[0], [], settings)
    assert problem == "alder is missing, so the list cannot be checked"
