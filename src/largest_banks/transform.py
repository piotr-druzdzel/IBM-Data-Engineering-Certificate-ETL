"""Transform: names become bank ids, and dollars become the currency in which a bank reports."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import date, timedelta

from largest_banks.errors import CheckFailed
from largest_banks.parse import Table
from largest_banks.settings import Bank

LONGEST_GAP = timedelta(days=7)  # over New Year the ECB pauses for a few days


@dataclass(frozen=True)
class Position:
    """One place in one list. The fields are the columns of the table `position`."""

    year: int
    rank: int
    bank: str
    assets_usd_bn: float
    assets_own_bn: float


def units_per_usd(
    euro_rates: Mapping[date, Mapping[str, float]], on: date, currencies: Iterable[str]
) -> dict[str, float]:
    """The price of one dollar in each currency on the date of a balance sheet.

    A balance sheet is a stock, not a flow, so it is converted at the rate of its date, or of
    the last working day before it. The ECB quotes against the euro: a dollar rate is one
    quote divided by another.
    """
    day = max((day for day in euro_rates if day <= on), default=date.min)
    if on - day > LONGEST_GAP:
        raise CheckFailed(f"the ECB has no exchange rates for {on}")
    quotes = {**euro_rates[day], "EUR": 1.0}
    if missing := set(currencies) - quotes.keys():
        raise CheckFailed(f"the ECB has no rate for {', '.join(sorted(missing))} on {day}")
    return {currency: quotes[currency] / quotes["USD"] for currency in currencies}


def to_positions(
    year: int, table: Table, banks: Mapping[str, Bank], rates: Mapping[str, float]
) -> list[Position]:
    positions = []
    for entry in table.entries:
        bank = banks[entry.page_name]
        own = entry.assets_usd_bn * rates[bank.currency]
        positions.append(Position(year, entry.rank, bank.id, entry.assets_usd_bn, round(own, 2)))
    return positions
