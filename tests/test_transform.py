"""Exchange rates through the euro, and dollars that become the currency of a bank."""

from __future__ import annotations

from datetime import date

import pytest

from largest_banks.errors import CheckFailed
from largest_banks.parse import read_euro_rates, read_table
from largest_banks.settings import Settings
from largest_banks.transform import to_positions, units_per_usd
from world import PAGES, RATES


@pytest.mark.parametrize(
    ("day", "yen", "euros"),
    [
        (date(2003, 12, 31), 200.0, 0.625),
        (date(2002, 12, 31), 100.0, 0.8),  # no quotes on this day: the day before counts
    ],
)
def test_a_dollar_rate_is_one_quote_divided_by_another(day: date, yen: float, euros: float) -> None:
    rates = units_per_usd(read_euro_rates(RATES), day, ["USD", "JPY", "EUR"])
    assert rates == pytest.approx({"USD": 1.0, "JPY": yen, "EUR": euros})


@pytest.mark.parametrize("day", [date(1999, 1, 4), date(2004, 1, 10)])
def test_refuses_a_date_without_rates(day: date) -> None:
    with pytest.raises(CheckFailed, match=f"no exchange rates for {day}"):
        units_per_usd(read_euro_rates(RATES), day, ["USD"])


def test_refuses_a_currency_without_a_rate() -> None:
    with pytest.raises(CheckFailed, match="no rate for ISK on 2003-12-31"):
        units_per_usd(read_euro_rates(RATES), date(2003, 12, 31), ["USD", "ISK"])


def test_names_become_ids_and_dollars_become_yen(settings: Settings) -> None:
    table = read_table(PAGES[103], settings.section, settings.depth)
    alder, birch, dogwood = to_positions(
        2003, table, settings.bank_by_page_name, {"USD": 1.0, "JPY": 200.0}
    )
    assert (alder.bank, alder.assets_usd_bn, alder.assets_own_bn) == ("alder", 2600, 2600)
    assert (birch.bank, birch.assets_usd_bn, birch.assets_own_bn) == ("birch", 2400, 480_000)
    assert (dogwood.year, dogwood.rank, dogwood.bank) == (2003, 3, "dogwood")
