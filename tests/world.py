"""An invented world for the tests: four banks, three yearly lists, and a web that is not there.

The figures are round, so that the answers of the SQL queries can be checked by hand.
"""

from __future__ import annotations

import hashlib
import io
import zipfile
from datetime import date
from pathlib import Path

import httpx

from largest_banks.settings import Bank, BankList, ReportedTotal, Settings, YearEndPage

FIXTURES = Path(__file__).parent / "fixtures"

# Revision -> wikitext. The first three are lists, the last one is a page at the end of a year.
PAGES = {
    101: (FIXTURES / "list_2001.wikitext").read_text(encoding="utf-8"),
    102: (FIXTURES / "list_2002.wikitext").read_text(encoding="utf-8"),
    103: (FIXTURES / "list_2003.wikitext").read_text(encoding="utf-8"),
    104: (FIXTURES / "year_end_2004.wikitext").read_text(encoding="utf-8"),
}

# Quotes for one euro. One dollar costs 100 yen in 2001 and 2002, and 200 yen in 2003.
# 31 December 2002 has no quotes, so those of the day before count.
RATES = """\
Date,USD,JPY,GBP,ISK,
2004-01-02,9.0,9.0,9.0,N/A,
2003-12-31,1.6,320.0,0.8,N/A,
2002-12-30,1.25,125.0,0.5,N/A,
2001-12-31,1.0,100.0,0.5,N/A,
"""


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _list(year: int, revision: int) -> BankList:
    return BankList(
        year=year,
        balance_sheet_date=date(year, 12, 31),
        source="Almanac",
        revision=revision,
        saved=date(year + 1, 5, 1),
        sha256=sha256(PAGES[revision]),
    )


def _bank(key: str, region: str, currency: str, *page_names: str) -> Bank:
    name = page_names[0]
    return Bank(id=key, name=name, region=region, currency=currency, page_names=page_names)


def _report(bank: str, day: date, currency: str, amount: float) -> ReportedTotal:
    return ReportedTotal(bank=bank, date=day, currency=currency, amount_bn=amount, source="Report")


def new_settings() -> Settings:
    return Settings(
        article="List of largest banks",
        section="By total assets",
        depth=3,
        control_banks=("alder",),
        control_tolerance=0.001,
        lists=(_list(2001, 101), _list(2002, 102), _list(2003, 103)),
        year_end_pages=(
            YearEndPage(
                year=2004,
                shows=2003,
                revision=104,
                saved=date(2004, 12, 30),
                sha256=sha256(PAGES[104]),
            ),
        ),
        banks=(
            _bank("alder", "North", "USD", "Alder Bank", "Alder Holdings"),
            _bank("birch", "South", "JPY", "Birch Bank"),
            _bank("cedar", "North", "EUR", "Cedar Bank"),
            _bank("dogwood", "South", "USD", "Dogwood Bank"),
        ),
        reported_totals=(
            _report("alder", date(2001, 12, 31), "USD", 2000.4),
            _report("alder", date(2002, 12, 31), "USD", 2200.0),
            _report("alder", date(2003, 12, 31), "USD", 2599.7),
            _report("birch", date(2001, 12, 31), "JPY", 250_000.0),
            _report("dogwood", date(2004, 9, 30), "USD", 1550.001),
            _report("birch", date(2004, 9, 30), "JPY", 2700.0),  # yen, not the dollars of page 104
        ),
    )


def zipped(text: str) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("eurofxref-hist.csv", text)
    return buffer.getvalue()


class FakeWeb:
    """Answers like Wikipedia and the ECB, and remembers what it was asked."""

    def __init__(self) -> None:
        self.pages = dict(PAGES)
        self.rates = zipped(RATES)
        self.trouble: list[httpx.Response | Exception] = []  # these come before the good answers
        self.requests: list[httpx.Request] = []

    def new_client(self) -> httpx.Client:
        return httpx.Client(transport=httpx.MockTransport(self._answer))

    def _answer(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if self.trouble:
            problem = self.trouble.pop(0)
            if isinstance(problem, Exception):
                raise problem
            return problem
        if request.url.host == "www.ecb.europa.eu":
            return httpx.Response(200, content=self.rates)
        asked = [int(number) for number in request.url.params["revids"].split("|")]
        found = [
            {"revid": number, "slots": {"main": {"content": self.pages[number]}}}
            for number in asked
            if number in self.pages
        ]
        return httpx.Response(200, json={"query": {"pages": [{"revisions": found}]}})
