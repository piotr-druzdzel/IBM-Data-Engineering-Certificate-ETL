"""The SQL questions, asked to the invented world. The expected answers were worked out by hand.

total assets        2001            2002            2003       page at the end of 2004
Alder (dollars)     2000            2200            2600       2600
Birch (yen)         3000 = 300,000  2500 = 250,000  2400 = 480,000 yen, now shown as 2700
Cedar (euros)       1000            1100.5
Dogwood (dollars)                                   1500       1550, its total of September
"""

from __future__ import annotations

import sqlite3

import pytest

from largest_banks.results import ask


def test_the_clean_table(database: sqlite3.Connection) -> None:
    table = ask(database, "largest_banks")
    assert len(table) == 9
    assert table[-2] == {
        "year": 2003,
        "balance_sheet_date": "2003-12-31",
        "rank": 2,
        "bank": "Birch Bank",
        "region": "South",
        "assets_usd_bn": 2400.0,
        "currency": "JPY",
        "units_per_usd": 200.0,
        "assets_own_bn": 480_000.0,
        "source": "Almanac",
        "wikipedia_revision": 103,
    }


def test_rank_changes(database: sqlite3.Connection) -> None:
    ranks = [
        (row["name"], row["first_rank"], row["last_rank"], row["lists_in_top_ten"])
        for row in ask(database, "rank_changes")
    ]
    assert ranks == [
        ("Alder Bank", 2, 1, 3),
        ("Birch Bank", 1, 2, 3),
        ("Dogwood Bank", None, 3, 1),
        ("Cedar Bank", 3, None, 2),
    ]


def test_regions(database: sqlite3.Connection) -> None:
    totals = {
        (row["year"], row["region"]): (
            row["banks"],
            row["assets_usd_bn"],
            row["share_percent"],
            row["assets_at_first_rates"],
        )
        for row in ask(database, "regions")
    }
    assert totals[2001, "North"] == pytest.approx((2, 3000, 50, 3000))
    assert totals[2003, "North"] == pytest.approx((1, 2600, 40, 2600))
    assert totals[2003, "South"] == pytest.approx((2, 3900, 60, 4800 + 1500))


def test_growth_in_dollars_and_in_the_own_currency(database: sqlite3.Connection) -> None:
    alder, birch = ask(database, "growth")
    assert (alder["name"], birch["name"]) == ("Alder Bank", "Birch Bank")
    assert alder["growth_usd_percent"] == alder["growth_own_percent"] == pytest.approx(30)
    assert birch["growth_usd_percent"] == pytest.approx(-20)
    assert birch["growth_own_percent"] == pytest.approx(60)


def test_the_last_list_at_the_first_exchange_rates(database: sqlite3.Connection) -> None:
    """With 100 instead of 200 yen for a dollar, 480,000 billion yen are 4,800 billion dollars."""
    ranks = [
        (row["name"], row["rank"], row["rank_at_first_rates"], row["assets_at_first_rates"])
        for row in ask(database, "constant_rates")
    ]
    assert ranks == [
        ("Birch Bank", 2, 1, 4800),
        ("Alder Bank", 1, 2, 2600),
        ("Dogwood Bank", 3, 3, 1500),
    ]


def test_the_last_list_at_the_rates_of_every_list(database: sqlite3.Connection) -> None:
    places = [(row["rates_of"], row["name"], row["rank"]) for row in ask(database, "base_years")]
    assert places == [(2001, "Birch Bank", 1), (2002, "Birch Bank", 1), (2003, "Birch Bank", 2)]


def test_the_lists_compared_with_the_banks_own_reports(database: sqlite3.Connection) -> None:
    alder, birch = ask(database, "own_reports")
    assert (alder["name"], alder["lists"]) == ("Alder Bank", 3)
    assert alder["lowest_percent"] == pytest.approx(-0.02, abs=0.001)
    assert alder["highest_percent"] == pytest.approx(0.0115, abs=0.001)
    assert (birch["name"], birch["lists"]) == ("Birch Bank", 1)
    assert birch["lowest_percent"] == birch["highest_percent"] == pytest.approx(20)


def test_what_changed_on_the_page_since_the_list(database: sqlite3.Connection) -> None:
    [page] = ask(database, "page_drift")
    assert page["column_header"] == "Total assets (2004) (US$ Billion)"
    assert page["balance_sheet_date"] == "2003-12-31"
    assert (page["changed_figures"], page["changed_ranks"]) == (2, 2)

    birch, dogwood = ask(database, "page_changes")
    assert (birch["name"], birch["listed_rank"], birch["rank"]) == ("Birch Bank", 2, 1)
    assert birch["change_percent"] == pytest.approx(12.5)
    assert birch["reported_for"] is None
    assert (dogwood["listed_usd_bn"], dogwood["shown_usd_bn"]) == (1500, 1550)
    assert dogwood["reported_for"] == "2004-09-30"
