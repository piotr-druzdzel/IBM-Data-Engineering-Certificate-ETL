"""The pipeline: extract, parse, check, transform, check again, load."""

from __future__ import annotations

import logging
import time
from contextlib import closing
from pathlib import Path

from largest_banks import load
from largest_banks.checks import control_problems, table_problems
from largest_banks.errors import CheckFailed
from largest_banks.fetch import Fetcher
from largest_banks.log import event
from largest_banks.parse import LayoutError, Table, read_euro_rates, read_table
from largest_banks.settings import Settings
from largest_banks.transform import to_positions, units_per_usd


def run(settings: Settings, fetcher: Fetcher, database: Path) -> None:
    """One complete run. It loads everything or nothing, and is logged in both cases."""
    started = time.monotonic()
    with closing(load.connect(database)) as connection:
        number = load.start_run(connection)
        event("run_started", run=number, database=database)
        try:
            tables = build_tables(settings, fetcher)
            counts = load.replace_tables(connection, number, tables)
        except Exception as error:
            load.fail_run(connection, number, str(error))
            event("run_failed", logging.ERROR, run=number, reason=error)
            raise
    event("loaded", run=number, **counts)
    event("run_finished", run=number, seconds=round(time.monotonic() - started, 2))


def build_tables(settings: Settings, fetcher: Fetcher) -> load.Tables:
    """The rows of all tables. Nothing is written before every check has passed."""
    pages = fetcher.revisions([*settings.lists, *settings.year_end_pages])
    dates = {bank_list.year: bank_list.balance_sheet_date for bank_list in settings.lists}
    euro_rates = read_euro_rates(fetcher.euro_rates(max(dates.values())))
    rates = {year: units_per_usd(euro_rates, on, settings.currencies) for year, on in dates.items()}

    positions = []
    for bank_list in settings.lists:
        table = checked_table(bank_list.revision, pages[bank_list.revision], settings)
        rows = to_positions(
            bank_list.year, table, settings.bank_by_page_name, rates[bank_list.year]
        )
        reject(bank_list.revision, control_problems(bank_list, rows, settings))
        positions += rows

    year_end_pages, year_end_positions = [], []
    for page in settings.year_end_pages:
        table = checked_table(page.revision, pages[page.revision], settings)
        year_end_pages.append(
            (page.year, page.shows, table.assets_header, page.revision, page.saved.isoformat())
        )
        year_end_positions += [
            (page.year, e.rank, settings.bank_by_page_name[e.page_name].id, e.assets_usd_bn)
            for e in table.entries
        ]
    event("checked", lists=len(settings.lists), year_end_pages=len(year_end_pages))

    return {
        "bank": [(b.id, b.name, b.region, b.currency) for b in settings.banks],
        "bank_list": [
            (b.year, b.balance_sheet_date.isoformat(), b.source, b.revision, b.saved.isoformat())
            for b in settings.lists
        ],
        "position": [(p.year, p.rank, p.bank, p.assets_usd_bn, p.assets_own_bn) for p in positions],
        "exchange_rate": [
            (year, currency, round(rate, 6))
            for year, by_currency in rates.items()
            for currency, rate in sorted(by_currency.items())
        ],
        "reported_total": [
            (t.bank, t.date.isoformat(), t.amount_bn, t.source) for t in settings.reported_totals
        ],
        "year_end_page": year_end_pages,
        "year_end_position": year_end_positions,
    }


def checked_table(revision: int, wikitext: str, settings: Settings) -> Table:
    try:
        table = read_table(wikitext, settings.section, settings.depth)
    except LayoutError as error:
        raise CheckFailed(f"revision {revision}: {error}") from error
    reject(revision, table_problems(table, settings))
    return table


def reject(revision: int, problems: list[str]) -> None:
    if problems:
        raise CheckFailed(f"revision {revision}: {'; '.join(problems)}")
