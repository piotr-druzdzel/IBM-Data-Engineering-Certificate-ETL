"""Checks: a list is loaded only if it passes all of them.

Each check returns every problem it finds, in words, so that one run shows them all.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable
from itertools import pairwise

from largest_banks.parse import Table
from largest_banks.settings import BankList, Settings
from largest_banks.transform import Position

# Wide on purpose: they catch a wrong unit or a lost digit, not an unusual year.
SMALLEST_BN, LARGEST_BN = 500, 20_000


def table_problems(table: Table, settings: Settings) -> list[str]:
    """Is this a complete ranking of known banks, in order, with plausible figures?"""
    problems = []
    ranks = [entry.rank for entry in table.entries]
    if ranks != list(range(1, settings.depth + 1)):
        problems.append(f"the ranks should run from 1 to {settings.depth}, but they are {ranks}")
    for above, below in pairwise(table.entries):
        if below.assets_usd_bn > above.assets_usd_bn:
            problems.append(
                f"rank {below.rank} ({below.assets_usd_bn:,}) is larger than"
                f" rank {above.rank} ({above.assets_usd_bn:,})"
            )
    names: Counter[str] = Counter()
    for entry in table.entries:
        if bank := settings.bank_by_page_name.get(entry.page_name):
            names[bank.name] += 1
        else:
            problems.append(f"unknown bank {entry.page_name!r}, add it to reference/banks.toml")
        if not SMALLEST_BN <= entry.assets_usd_bn <= LARGEST_BN:
            problems.append(f"{entry.page_name}: implausible total of {entry.assets_usd_bn:,}")
    problems += [f"{name} is listed {count} times" for name, count in names.items() if count > 1]
    return problems


def control_problems(
    bank_list: BankList, positions: Iterable[Position], settings: Settings
) -> list[str]:
    """Do the control banks match their own reports for the balance-sheet date?"""
    listed = {position.bank: position.assets_own_bn for position in positions}
    reported = {
        total.bank: total.amount_bn
        for total in settings.reported_totals
        if total.date == bank_list.balance_sheet_date
    }
    problems = []
    for bank in settings.control_banks:
        if bank not in listed or bank not in reported:
            problems.append(f"{bank} is missing, so the list cannot be checked")
        elif abs(listed[bank] / reported[bank] - 1) > settings.control_tolerance:
            problems.append(
                f"{bank} has {listed[bank]:,.2f} but reported {reported[bank]:,.2f}"
                f" for {bank_list.balance_sheet_date}"
            )
    return problems
