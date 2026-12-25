"""The network code against a web that is slow, busy, wrong or gone."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import httpx
import pytest

from largest_banks import fetch
from largest_banks.errors import CheckFailed, SourceUnavailable
from largest_banks.fetch import Fetcher
from largest_banks.settings import Settings
from world import PAGES, RATES, FakeWeb

LAST = date(2003, 12, 31)


@pytest.fixture
def waits() -> list[float]:
    """The seconds for which the code would have slept."""
    return []


@pytest.fixture
def fetcher(web: FakeWeb, tmp_path: Path, waits: list[float]) -> Fetcher:
    return Fetcher(web.new_client(), tmp_path, sleep=waits.append)


def test_all_revisions_come_with_one_request(
    fetcher: Fetcher, web: FakeWeb, settings: Settings
) -> None:
    assert fetcher.revisions([*settings.lists, *settings.year_end_pages]) == PAGES
    assert len(web.requests) == 1


def test_the_second_time_nothing_is_downloaded(
    fetcher: Fetcher, web: FakeWeb, settings: Settings
) -> None:
    for _ in range(2):
        assert len(fetcher.revisions(settings.lists)) == 3
        assert fetcher.euro_rates(LAST) == RATES
    assert len(web.requests) == 2


def test_a_damaged_copy_is_downloaded_again(
    fetcher: Fetcher, web: FakeWeb, settings: Settings, tmp_path: Path
) -> None:
    fetcher.revisions(settings.lists)
    (tmp_path / "wikipedia" / "102.wikitext").write_text("half a pa", encoding="utf-8")
    assert fetcher.revisions(settings.lists)[102] == PAGES[102]
    assert web.requests[-1].url.params["revids"] == "102"


def test_a_newer_list_needs_a_newer_file_of_rates(fetcher: Fetcher, web: FakeWeb) -> None:
    fetcher.euro_rates(LAST)
    fetcher.euro_rates(date(2004, 12, 31))
    assert len(web.requests) == 2


def test_another_text_than_the_pinned_one_is_refused(
    fetcher: Fetcher, web: FakeWeb, settings: Settings, tmp_path: Path
) -> None:
    web.pages[102] += "one more line"
    with pytest.raises(CheckFailed, match="revision 102 has the SHA-256"):
        fetcher.revisions(settings.lists)
    assert not (tmp_path / "wikipedia" / "102.wikitext").exists()


def test_waits_as_long_as_the_server_asks(
    fetcher: Fetcher, web: FakeWeb, waits: list[float]
) -> None:
    web.trouble = [
        httpx.Response(429, headers={"Retry-After": "7"}),
        httpx.Response(503),
        httpx.ConnectTimeout("no answer"),
    ]
    assert fetcher.euro_rates(LAST) == RATES
    assert waits == [7, 4, 8]


def test_gives_up_after_the_last_attempt(
    fetcher: Fetcher, web: FakeWeb, waits: list[float]
) -> None:
    web.trouble = [httpx.Response(503)] * 9
    with pytest.raises(SourceUnavailable, match="failed with HTTP 503 after 5 attempt"):
        fetcher.euro_rates(LAST)
    assert waits == [2, 4, 8, 16]


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(httpx.Response(404), id="our request is wrong"),
        pytest.param(httpx.Response(429, headers={"Retry-After": "3600"}), id="too long a wait"),
    ],
)
def test_does_not_repeat_a_request_that_cannot_succeed(
    answer: httpx.Response, fetcher: Fetcher, web: FakeWeb, waits: list[float]
) -> None:
    web.trouble = [answer]
    with pytest.raises(SourceUnavailable, match="after 1 attempt"):
        fetcher.euro_rates(LAST)
    assert waits == []


def test_a_missing_revision_is_reported(fetcher: Fetcher, web: FakeWeb, settings: Settings) -> None:
    del web.pages[103]
    with pytest.raises(SourceUnavailable, match="does not return revision 103"):
        fetcher.revisions(settings.lists)


def test_an_error_page_is_not_taken_for_data(
    fetcher: Fetcher, web: FakeWeb, settings: Settings, tmp_path: Path
) -> None:
    web.trouble = [httpx.Response(200, text="<html>Sorry</html>")] * 2
    with pytest.raises(SourceUnavailable, match="not JSON"):
        fetcher.revisions(settings.lists)
    with pytest.raises(SourceUnavailable, match="not a zip file"):
        fetcher.euro_rates(LAST)
    assert list(tmp_path.iterdir()) == []


def test_many_revisions_are_split_into_several_requests(
    fetcher: Fetcher, web: FakeWeb, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(fetch, "REVISIONS_PER_REQUEST", 2)
    assert len(fetcher.revisions(settings.lists)) == 3
    assert [request.url.params["revids"] for request in web.requests] == ["101|102", "103"]


def test_the_client_says_what_it_is_and_nothing_about_who_runs_it() -> None:
    with fetch.new_client() as client:
        assert client.headers["User-Agent"] == "largest-banks-etl/1.0"
