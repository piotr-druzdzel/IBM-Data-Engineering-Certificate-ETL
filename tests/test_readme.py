"""The README and the charts say what the results say.

The tables of the README are generated, so they are only compared. Its text is written by hand:
each phrase with a number is built again here from the results, and no other number may appear.
"""

from __future__ import annotations

import math
import re
import sqlite3
from collections.abc import Callable
from datetime import date
from pathlib import Path

import pytest
from matplotlib.figure import Figure

from largest_banks import charts, cli, fetch
from largest_banks.errors import CheckFailed, SourceUnavailable
from largest_banks.readme import render
from largest_banks.results import QUESTIONS, ask, read_results
from largest_banks.settings import load_settings

ROOT = Path(__file__).parents[1]
README = (ROOT / "README.md").read_text(encoding="utf-8")
TABLE, ANSWERS = read_results(ROOT / "results")

DATE = {row["year"]: date.fromisoformat(row["balance_sheet_date"]) for row in ANSWERS["lists"]}
RANK = {(row["bank"], row["year"]): row["rank"] for row in TABLE}
RANK_AT_FIRST_RATES = {row["name"]: row["rank_at_first_rates"] for row in ANSWERS["constant_rates"]}
REGION = {(row["region"], row["year"]): row for row in ANSWERS["regions"]}
PAGE = {row["year"]: row for row in ANSWERS["page_drift"]}
CHANGE = {(row["year"], row["name"]): row for row in ANSWERS["page_changes"]}

BIG_FOUR = {"ICBC", "China Construction Bank", "Agricultural Bank of China", "Bank of China"}
WORDS = ["no", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"]


def nth(rank: int) -> str:
    return f"{rank}{ {1: 'st', 2: 'nd', 3: 'rd'}.get(rank, 'th') }"  # ranks go up to 20


def day(when: date) -> str:
    return f"{when.day} {when:%B}"


def share(region: str, year: int) -> str:
    return f"{REGION[region, year]['share_percent']:.0f}%"


def years_with_changes() -> str:
    changed = sum(page["changed_figures"] > 0 for page in PAGE.values())
    return f"{WORDS[changed]} of {WORDS[len(PAGE)]} years"


def introduction() -> list[str]:
    seven = [row for row in TABLE if row["year"] == 2012 and row["rank"] <= 7]
    european = sum(row["region"] == "Europe" for row in seven)
    since_2015 = sum(year >= 2015 for year in DATE)
    [mufg] = [row for row in ANSWERS["growth"] if row["name"] == "MUFG"]
    return [
        f"banks, {min(DATE)} to {max(DATE)}",
        f"in every list from {min(DATE)} to {max(DATE)}",
        f"reads {len(DATE)} rankings",
        f"At the end of 2012, {WORDS[european]} of the seven largest banks were European",
        f"In all {WORDS[since_2015]} lists since 2015, places 1 to 4",
        f"held {share('China', 2012)} of the assets of the twenty largest banks in 2012"
        f" and {share('China', 2025)} in 2025",
        f"Europe's share fell from {share('Europe', 2012)} to {share('Europe', 2025)}",
        f"MUFG grew by {mufg['growth_own_percent']:.0f}% in yen but only by"
        f" {mufg['growth_usd_percent']:.0f}% in dollars, and fell from"
        f" {nth(RANK['MUFG', 2012])} to {nth(RANK['MUFG', 2025])} place",
        f"At the exchange rates of 2012 it would still be {nth(RANK_AT_FIRST_RATES['MUFG'])}",
        f"At the end of {years_with_changes()}, its top ten had figures",
    ]


def finding_1() -> list[str]:
    icbc, *others = sorted(RANK[bank, 2012] for bank in BIG_FOUR)
    assert icbc == RANK["ICBC", 2012] == 1
    assert ("Deutsche Bank", 2025) not in RANK
    assert RANK["JPMorgan Chase", 2025] < RANK["Bank of America", 2025]
    return [
        f"ICBC was already first in 2012. The other three were {nth(others[0])}, {nth(others[1])}"
        f" and {nth(others[2])}",
        f"By {DATE[2015]:%B %Y} they had passed every bank from another country",
        f"HSBC fell from {nth(RANK['HSBC', 2012])} to {nth(RANK['HSBC', 2025])} place",
        f"Deutsche Bank from {nth(RANK['Deutsche Bank', 2012])} place out of the top twenty",
        f"JPMorgan Chase, rose from {nth(RANK['JPMorgan Chase', 2012])}"
        f" to {nth(RANK['JPMorgan Chase', 2025])}",
    ]


def finding_2() -> list[str]:
    def trillions(year: int, column: str) -> tuple[float, float]:
        """The banks of China, and those of all other regions."""
        totals = {region: REGION[region, year][column] / 1000 for region in charts.REGIONS}
        return totals.pop("China"), sum(totals.values())

    first, first_others = trillions(2012, "assets_usd_bn")
    last, last_others = trillions(2025, "assets_usd_bn")
    restated, restated_others = trillions(2025, "assets_at_first_rates")
    growth = last + last_others - first - first_others
    restated_growth = restated + restated_others - first - first_others
    assert f"{first_others:.0f}" == f"{last_others:.0f}"
    return [
        f"grew from {first + first_others:.1f} to {last + last_others:.1f} trillion dollars",
        f"China's banks account for {(last - first) / growth:.0%} of the increase",
        f"there were {WORDS[REGION['China', 2012]['banks']]} of them on the first list"
        f" and {WORDS[REGION['China', 2025]['banks']]} on the last",
        f"all other regions together stayed at about {last_others:.0f} trillion",
        "at the exchange rates of 2012, the other regions would have grown"
        f" from {first_others:.1f} to {restated_others:.1f} trillion dollars",
        f"would account for {(restated - first) / restated_growth:.0%} of the increase",
    ]


def finding_3() -> list[str]:
    def in_top_ten(base_year: int) -> list[str]:
        rows = [row for row in ANSWERS["base_years"] if row["rates_of"] == base_year]
        return [row["name"] for row in rows if row["rank"] <= 10]

    rates = [row for row in ANSWERS["exchange_rates"] if row["currency"] == "JPY"]
    yen = {row["year"]: row["units_per_usd"] for row in rates}
    assert min(yen.values()) == yen[2012]  # "stronger on the date of the first list than ..."
    assert all(in_top_ten(year) == ["MUFG"] for year in DATE if 2014 <= year <= 2024)
    banks = [row for row in ANSWERS["constant_rates"] if row["region"] == "Japan"]
    mufg, sumitomo, mizuho = (nth(row["rank_at_first_rates"]) for row in banks)
    three, two = (WORDS[len(in_top_ten(year))] for year in (2012, 2013))
    return [
        f"A dollar cost {yen[2012]:.0f} yen on the date of the first list"
        f" and {yen[2025]:.0f} yen on the date of the last one",
        "how much the largest bank for each currency grew from 2012 to 2025",
        "converts the balance sheets of 2025 at the rates of 2012",
        "twenty largest banks of 2025 ranked in dollars, and again at the exchange rates of 2012",
        f"{three.capitalize()} Japanese banks would be in the top ten: MUFG {mufg},"
        f" Sumitomo Mitsui {sumitomo} and Mizuho {mizuho}",
        "In dollars they are {}, {} and {}".format(*(nth(row["rank"]) for row in banks)),
        f"At the rates of 2013, {two} of the three would be in the top ten, and at the rates of"
        " 2014 to 2024 only MUFG",
    ]


def finding_4() -> list[str]:
    reports = {row["name"]: row for row in ANSWERS["own_reports"]}
    exact = [reports[name] for name in ("Bank of America", "JPMorgan Chase", "Wells Fargo")]
    largest_gap = max(
        abs(row[end]) for row in exact for end in ("lowest_percent", "highest_percent")
    )
    for name in ("ICBC", "BNP Paribas", "MUFG"):
        assert max(-reports[name]["lowest_percent"], reports[name]["highest_percent"]) < 0.5
    jpmorgan, hsbc, page_of_2021 = CHANGE[2019, "JPMorgan Chase"], CHANGE[2026, "HSBC"], PAGE[2021]
    assert page_of_2021["changed_figures"] == 0
    assert "(2020)" in page_of_2021["column_header"]
    assert all(change["change_percent"] > 0 for change in CHANGE.values())
    return [
        f"holds {sum(row['lists'] for row in reports.values())} totals"
        f" that {WORDS[len(reports)]} banks reported",
        f"The {sum(row['lists'] for row in exact)} figures of Bank of America, JPMorgan Chase and"
        f" Wells Fargo are within {math.ceil(100 * largest_gap) / 100}% of their reports",
        "stays within 0.5%",
        f"at the end of each year from {min(PAGE)} to {max(PAGE)}",
        f"In December 2019 the list of {PAGE[2019]['balance_sheet_date'][:4]} showed JPMorgan Chase"
        f" with its total of {day(date.fromisoformat(jpmorgan['reported_for']))} 2019",
        f"In December 2026, a new figure lifts HSBC from {nth(hsbc['listed_rank'])}"
        f" to {nth(hsbc['rank'])} place",
        f"All {WORDS[len(CHANGE)]} changed figures are higher than the ones in the list",
        f"the figures were still those of {page_of_2021['balance_sheet_date'][:4]}, but the header",
        "In December 2021",
        "said 2020",
    ]


def the_rest() -> list[str]:
    relbanks = max(row["year"] for row in ANSWERS["lists"] if row["source"] == "Relbanks")
    first, last = sorted(year for name, year in RANK if name == "China Development Bank")
    unavailable, refused = SourceUnavailable.exit_code, CheckFailed.exit_code
    return [
        "the list of 2018 was read from the page of December 2019",
        f"makes up to {fetch.ATTEMPTS} attempts, then stops | {unavailable} |",
        f"does not match its SHA-256 | stops | {refused} |",
        f"stops and names the revision and the reason | {refused} |",
        f"stops and lists every problem | {refused} |",
        f"stops and shows both figures | {refused} |",
        f"the lists up to {relbanks} are from Relbanks",
        f"China Development Bank is only in the lists of {first} and {last}",
        f"The lists are read down to the {nth(load_settings().depth)} place",
        f"{DATE[2013].year} is from {day(DATE[2013])} and {DATE[2015].year} from {day(DATE[2015])}",
        "For 2020 the page never had a complete list",
        "The ten year-end pages of finding 4",
        "Python 3.12+",
        "Every page is pinned by its revision number and SHA-256",
        "CC BY-SA 4.0",
    ]


SECTIONS = [introduction, finding_1, finding_2, finding_3, finding_4, the_rest]


def prose() -> str:
    """The text of the README without code, generated tables, link targets and formatting."""
    text = re.sub(r"<!-- BEGIN.*?<!-- END.*?-->", "", README, flags=re.DOTALL)
    text = re.sub(r"```.*?```|`.*?`|\]\(.*?\)", "", text, flags=re.DOTALL)
    text = re.sub(r"^### \d\.", "", text, flags=re.MULTILINE)
    return " ".join(text.replace("**", "").split())


@pytest.mark.parametrize("section", SECTIONS)
def test_the_text_says_what_the_results_say(section: Callable[[], list[str]]) -> None:
    text = prose()
    assert [phrase for phrase in section() if phrase not in text] == []


def test_the_text_has_no_other_numbers() -> None:
    text = prose()
    for phrase in sorted((p for section in SECTIONS for p in section()), key=len, reverse=True):
        text = text.replace(phrase, "")
    assert re.findall(r".{0,20}\d.{0,20}", text) == []


def test_the_transcripts_show_the_same_numbers() -> None:
    replaced = CHANGE[2019, "JPMorgan Chase"]
    rows = f"bank_list={len(DATE)} position={len(TABLE)}"
    assert f"{rows} exchange_rate={len(ANSWERS['exchange_rates'])}" in README
    assert f"event=checked lists={len(DATE)} year_end_pages={len(PAGE)}" in README
    assert (
        f"jpmorgan_chase has {replaced['shown_usd_bn']:,} but reported"
        f" {replaced['listed_usd_bn']:,} for {DATE[2018]}"
    ) in README
    assert f"exit code {CheckFailed.exit_code}\n" in README
    deutsche = [(year, rank) for (bank, year), rank in RANK.items() if bank == "Deutsche Bank"]
    assert "'deutsche_bank'\"\n" + "\n".join(map(str, deutsche)) + "\n```" in README


def text_of(figure: Figure) -> str:
    return " ".join(text.get_text() for text in [*figure.texts, *figure.axes[0].texts])


def test_the_title_of_the_ranking_is_true() -> None:
    for year in DATE:
        first_four = {bank for bank, listed in RANK if listed == year and RANK[bank, year] <= 4}
        assert (first_four == BIG_FOUR) is (year >= 2015)
    for row in ANSWERS["rank_changes"]:
        if row["region"] in ("Europe", "Japan"):
            assert row["last_rank"] is None or row["last_rank"] > row["first_rank"]
    exceptions = [
        f"{year}: {DATE[year]:%B}" if year in DATE else f"{year}: no list"
        for year in range(min(DATE), max(DATE) + 1)
        if DATE.get(year) != date(year, 12, 31)
    ]
    text = text_of(charts.ranking(TABLE))
    assert "China's four big state banks took the top; Europe and Japan moved down" in text
    assert f"at the end of each year ({', '.join(exceptions)})" in text


def test_the_title_of_the_constant_rates_is_true() -> None:
    rows = ANSWERS["constant_rates"]
    climbed = sum(row["region"] == "Japan" and row["rank_at_first_rates"] <= 10 for row in rows)
    text = text_of(charts.constant_rates(rows))
    assert f"exchange rates of 2012, {WORDS[climbed]} Japanese banks would be in the top" in text
    assert f"The twenty largest banks at the end of {max(DATE)}" in text
    assert f"At the rates of {day(DATE[2012])} 2012" in text


def test_the_title_of_the_page_drift_is_true() -> None:
    last_page = date.fromisoformat(PAGE[max(PAGE)]["saved"])
    text = text_of(charts.page_drift(ANSWERS["page_drift"], ANSWERS["page_changes"]))
    assert f"in {years_with_changes()} its top ten no longer matched its source" in text
    assert f"({last_page.year}: {day(last_page)})" in text


def test_report_draws_the_charts_and_leaves_the_tables_as_they_are(tmp_path: Path) -> None:
    readme, images = tmp_path / "README.md", tmp_path / "images"
    readme.write_text(README, encoding="utf-8")
    folders = ["--readme", str(readme), "--images", str(images), "--results", str(ROOT / "results")]
    assert cli.main(["report", *folders]) == 0
    assert readme.read_text(encoding="utf-8") == README
    assert {path.name for path in images.iterdir()} == {
        path.name for path in (ROOT / "images").iterdir()
    }


def test_a_missing_part_of_the_readme_is_an_error() -> None:
    with pytest.raises(ValueError, match="no part 'lists'"):
        render(README.replace("<!-- END generated:lists -->", ""), ROOT / "results")


def test_the_results_are_those_of_the_pinned_revisions_and_the_queries(
    database: sqlite3.Connection,
) -> None:
    """Fails when a list or a query was changed and the pipeline was not run again."""
    pinned = load_settings()
    assert [row["revision"] for row in ANSWERS["lists"]] == [pin.revision for pin in pinned.lists]
    assert [row["saved"] for row in ANSWERS["page_drift"]] == [
        page.saved.isoformat() for page in pinned.year_end_pages
    ]
    assert list(ANSWERS) == list(QUESTIONS)
    for question, rows in ANSWERS.items():
        assert list(rows[0]) == list(ask(database, question)[0]), question


def test_links_lead_to_files() -> None:
    targets = re.findall(r"\]\((?!https?://|#)(.+?)\)", README)
    assert [target for target in targets if not (ROOT / target).exists()] == []
