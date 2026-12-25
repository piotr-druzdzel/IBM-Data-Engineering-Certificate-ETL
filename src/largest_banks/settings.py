"""What the pipeline reads, as typed objects: pinned revisions, banks, reported totals.

The values are in `reference/`. A new list on the page is a new entry there, not new code.
"""

from __future__ import annotations

import csv
import tomllib
from dataclasses import dataclass
from datetime import date
from functools import cached_property
from importlib.resources import files

REFERENCE = files("largest_banks") / "reference"


@dataclass(frozen=True, kw_only=True)
class PinnedRevision:
    """One saved revision of the article, fixed by its number and the SHA-256 of its text."""

    year: int
    revision: int
    saved: date
    sha256: str


@dataclass(frozen=True, kw_only=True)
class BankList(PinnedRevision):
    """A published ranking. Its year is the year of the balance sheets."""

    balance_sheet_date: date
    source: str


@dataclass(frozen=True, kw_only=True)
class YearEndPage(PinnedRevision):
    """The page as it stood at the end of a year, and the year of the list that it shows."""

    shows: int


@dataclass(frozen=True, kw_only=True)
class Bank:
    id: str
    name: str
    region: str
    currency: str
    page_names: tuple[str, ...]


@dataclass(frozen=True, kw_only=True)
class ReportedTotal:
    """Total assets as the bank itself reported them, in billions of its own currency."""

    bank: str
    date: date
    currency: str
    amount_bn: float
    source: str


@dataclass(frozen=True, kw_only=True)
class Settings:
    article: str
    section: str
    depth: int
    control_banks: tuple[str, ...]
    control_tolerance: float
    lists: tuple[BankList, ...]
    year_end_pages: tuple[YearEndPage, ...]
    banks: tuple[Bank, ...]
    reported_totals: tuple[ReportedTotal, ...]

    @cached_property
    def bank_by_page_name(self) -> dict[str, Bank]:
        return {name: bank for bank in self.banks for name in bank.page_names}

    @cached_property
    def currencies(self) -> tuple[str, ...]:
        return tuple(sorted({bank.currency for bank in self.banks} | {"USD"}))


def load_settings() -> Settings:
    lists = tomllib.loads((REFERENCE / "lists.toml").read_text(encoding="utf-8"))
    banks = tomllib.loads((REFERENCE / "banks.toml").read_text(encoding="utf-8"))["banks"]
    totals = csv.DictReader(
        (REFERENCE / "reported_totals.csv").read_text(encoding="utf-8").splitlines()
    )
    return Settings(
        article=lists["article"],
        section=lists["section"],
        depth=lists["depth"],
        control_banks=tuple(lists["control_banks"]),
        control_tolerance=lists["control_tolerance"],
        lists=tuple(BankList(**entry) for entry in lists["list"]),
        year_end_pages=tuple(YearEndPage(**entry) for entry in lists["year_end_page"]),
        banks=tuple(
            Bank(
                id=key,
                name=entry["name"],
                region=entry["region"],
                currency=entry["currency"],
                page_names=tuple(entry["page_names"]),
            )
            for key, entry in banks.items()
        ),
        reported_totals=tuple(
            ReportedTotal(
                bank=row["bank"],
                date=date.fromisoformat(row["date"]),
                currency=row["currency"],
                amount_bn=float(row["amount_bn"]),
                source=row["source"],
            )
            for row in totals
        ),
    )
