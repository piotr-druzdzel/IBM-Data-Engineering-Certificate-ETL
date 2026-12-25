"""The reference data in the package: a typing error there should not reach a run."""

from __future__ import annotations

import re
from collections import Counter
from itertools import pairwise

import pytest

from largest_banks.charts import REGIONS
from largest_banks.settings import Settings, load_settings


@pytest.fixture(scope="module")
def reference() -> Settings:
    return load_settings()


def test_every_revision_is_pinned_once(reference: Settings) -> None:
    pins = [*reference.lists, *reference.year_end_pages]
    assert len({pin.revision for pin in pins}) == len(pins)
    assert all(re.fullmatch(r"[0-9a-f]{64}", pin.sha256) for pin in pins)


def test_the_lists_are_in_order(reference: Settings) -> None:
    for earlier, later in pairwise(reference.lists):
        assert earlier.year < later.year
        assert earlier.saved < later.saved
    for bank_list in reference.lists:
        assert bank_list.balance_sheet_date.year == bank_list.year
        assert bank_list.balance_sheet_date < bank_list.saved


def test_a_year_end_page_shows_a_list_that_was_there_before(reference: Settings) -> None:
    lists = {bank_list.year: bank_list for bank_list in reference.lists}
    for page in reference.year_end_pages:
        assert page.saved.year == page.year
        assert lists[page.shows].balance_sheet_date < page.saved


def test_a_name_on_the_page_belongs_to_one_bank(reference: Settings) -> None:
    names = Counter(name for bank in reference.banks for name in bank.page_names)
    assert names.most_common(1)[0][1] == 1


def test_every_region_has_a_colour(reference: Settings) -> None:
    assert {bank.region for bank in reference.banks} == set(REGIONS)


def test_reported_totals_are_in_the_currency_of_the_bank(reference: Settings) -> None:
    currency = {bank.id: bank.currency for bank in reference.banks}
    for total in reference.reported_totals:
        assert total.currency == currency[total.bank], total
        assert total.source


def test_control_banks_have_a_report_for_every_list(reference: Settings) -> None:
    reports = {(total.bank, total.date) for total in reference.reported_totals}
    for bank_list in reference.lists:
        for bank in reference.control_banks:
            assert (bank, bank_list.balance_sheet_date) in reports
