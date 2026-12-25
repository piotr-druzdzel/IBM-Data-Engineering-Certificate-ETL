# The world's largest banks, 2012 to 2025: a small ETL pipeline

[![CI](https://github.com/piotr-druzdzel/IBM-Data-Engineering-Certificate-ETL/actions/workflows/ci.yml/badge.svg)](https://github.com/piotr-druzdzel/IBM-Data-Engineering-Certificate-ETL/actions/workflows/ci.yml)
![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue)

Which banks are the largest in the world by total assets, and how did the order change? This pipeline reads 13 rankings from saved revisions of one Wikipedia article, checks them against banks' own reports, adds the exchange rates of the European Central Bank and loads everything into SQLite, where SQL queries give the answers. It is a project for the IBM Data Engineering certificate.

![Bump chart: the ten largest banks by total assets in every list from 2012 to 2025. Four Chinese banks climb to the first four places, while the lines of the European and Japanese banks go down.](images/ranking.png)

## In short

- **China's four big state banks took the top.** At the end of 2012, five of the seven largest banks were European. In all ten lists since 2015, places 1 to 4 belong to ICBC, China Construction Bank, Agricultural Bank of China and Bank of China.
- **China's share more than doubled.** Its banks held 21% of the assets of the twenty largest banks in 2012 and 49% in 2025. Europe's share fell from 45% to 23%.
- **The yen hides how much the Japanese banks grew.** MUFG grew by 87% in yen but only by 3% in dollars, and fell from 5th to 11th place. At the exchange rates of 2012 it would still be 5th.
- **The lists are close to the banks' own reports, but the live page drifts.** At the end of four of ten years, its top ten had figures that were not in the list it cited. That is why the pipeline reads pinned revisions.

## Findings

### 1. China's four big state banks took the top

ICBC was already first in 2012. The other three were 10th, 12th and 14th. By June 2015 they had passed every bank from another country, and the four have held the first four places in each list since. Over the same years HSBC fell from 2nd to 8th place, and Deutsche Bank from 3rd place out of the top twenty. The largest American bank, JPMorgan Chase, rose from 8th to 5th.

Query: [`rank_changes.sql`](src/largest_banks/sql/rank_changes.sql)

### 2. In dollars, almost all of the growth came from China

![Line chart: the share of China, Europe, the United States and Japan in the assets of the twenty largest banks. China's line rises and crosses Europe's falling line.](images/regions.png)

The assets of the twenty largest banks grew from 44.1 to 68.5 trillion dollars. China's banks account for 99% of the increase: there were four of them on the first list and seven on the last. The banks of all other regions together stayed at about 35 trillion.

Part of this is the strong dollar, which makes balance sheets in other currencies look smaller. With the same balance sheets at the exchange rates of 2012, the other regions would have grown from 34.9 to 42.3 trillion dollars, and China's banks would account for 79% of the increase.

Query: [`regions.sql`](src/largest_banks/sql/regions.sql)

### 3. The yen hides how much the Japanese banks grew

![Slope chart: the twenty largest banks of 2025 ranked in dollars, and again at the exchange rates of 2012. Three Japanese banks climb into the top ten.](images/constant-rates.png)

The rankings are in dollars, but most of the banks report in another currency. When the yen falls, a Japanese bank can move down in such a ranking even while its balance sheet grows. A dollar cost 86 yen on the date of the first list and 157 yen on the date of the last one. This is how much the largest bank for each currency grew from 2012 to 2025:

<!-- BEGIN generated:growth -->
| Bank | Reports in | Growth in dollars | Growth in its own currency |
| --- | --- | ---: | ---: |
| ICBC | CNY | +172% | +206% |
| JPMorgan Chase | USD | +88% | +88% |
| BNP Paribas | EUR | +30% | +46% |
| MUFG | JPY | +3% | +87% |
| Barclays | GBP | -13% | +4% |
<!-- END generated:growth -->

What would the ranking look like if exchange rates had not moved? This query converts the balance sheets of 2025 at the rates of 2012:

<!-- BEGIN generated:constant_rates_sql -->
```sql
-- What would the last list look like if exchange rates had not moved since the first one?
WITH restated AS (
    SELECT
        bank.name,
        bank.region,
        bank.currency,
        position.rank,
        position.assets_usd_bn,
        position.assets_own_bn / first_rate.units_per_usd AS assets_at_first_rates
    FROM position
    JOIN bank USING (bank)
    JOIN exchange_rate AS first_rate USING (currency)
    WHERE position.year = (SELECT max(year) FROM bank_list)
      AND first_rate.year = (SELECT min(year) FROM bank_list)
)
SELECT
    rank() OVER (ORDER BY assets_at_first_rates DESC) AS rank_at_first_rates,
    *
FROM restated
ORDER BY rank_at_first_rates;
```
<!-- END generated:constant_rates_sql -->

Three Japanese banks would be in the top ten: MUFG 5th, Sumitomo Mitsui 8th and Mizuho 10th. In dollars they are 11th, 17th and 19th. The size of the effect depends on the base year, because the yen was stronger on the date of the first list than on any later one. At the rates of 2013, two of the three would be in the top ten, and at the rates of 2014 to 2024 only MUFG.

Queries: [`growth.sql`](src/largest_banks/sql/growth.sql), [`constant_rates.sql`](src/largest_banks/sql/constant_rates.sql), [`base_years.sql`](src/largest_banks/sql/base_years.sql)

### 4. The lists are close to the banks' own reports, but the live page drifts

How good are numbers from Wikipedia? The repository holds 65 totals that eight banks reported for the dates of the lists, taken from their own filings:

<!-- BEGIN generated:own_reports -->
| Bank | Reports in | Lists | List compared with the bank's report |
| --- | --- | ---: | ---: |
| Bank of America | USD | 13 | 0.0% |
| JPMorgan Chase | USD | 13 | 0.0% |
| Wells Fargo | USD | 11 | 0.0% |
| ICBC | CNY | 2 | -0.2% to 0.1% |
| BNP Paribas | EUR | 2 | -0.1% to 0.4% |
| MUFG | JPY | 2 | -0.5% to -0.1% |
| HSBC | USD | 9 | -3.9% to 0.0% |
| Citigroup | USD | 13 | -8.7% to 0.0% |
<!-- END generated:own_reports -->

The 37 figures of Bank of America, JPMorgan Chase and Wells Fargo are within 0.02% of their reports. For ICBC, BNP Paribas and MUFG the comparison includes the conversion at the rates of the ECB, and stays within 0.5%. HSBC and Citigroup are lower than their reports in some of the newer lists, because S&P [adjusts its totals](https://www.spglobal.com/market-intelligence/en/news-insights/articles/2025/4/the-worlds-largest-banks-by-assets-2025-88424232) for pending and completed deals.

![Grid: the top ten on the page at the end of each year from 2017 to 2026. Figures that differ from the cited list are marked in four of the ten years.](images/page-drift.png)

The live page is another matter. Between two lists, editors replace single figures, while the other banks keep the old date. In December 2019 the list of 2018 showed JPMorgan Chase with its total of 30 June 2019. In December 2026, a new figure lifts HSBC from 8th to 6th place. All ten changed figures are higher than the ones in the list. In December 2021 the figures were still those of 2019, but the header of the column said 2020.

A simple scraper of the live page would load such a mix without a warning. This pipeline reads revisions that are pinned by number and checksum, and refuses a list if either of two control banks does not match its own report for that date.

Queries: [`own_reports.sql`](src/largest_banks/sql/own_reports.sql), [`page_drift.sql`](src/largest_banks/sql/page_drift.sql), [`page_changes.sql`](src/largest_banks/sql/page_changes.sql)

## How it works

```mermaid
flowchart LR
    wiki["Wikipedia<br/>13 lists, 10 year-end pages"] --> fetch["fetch<br/>cache, checksums"]
    ecb["European Central Bank<br/>exchange rates"] --> fetch
    fetch --> parse["parse and convert<br/>text to typed rows"]
    parse --> check{"check"}
    reports["totals reported<br/>by the banks"] --> check
    check -->|all pass| load[("load<br/>SQLite")]
    check -->|any fails| stop["stop<br/>nothing is loaded"]
    load -->|SQL| results["results, charts,<br/>README tables"]
```

A complete run, with both downloads:

```console
$ uv run largest-banks run
time=2026-12-25T17:42:01Z level=info event=run_started run=1 database=data/largest_banks.db
time=2026-12-25T17:42:02Z level=info event=extracted source=wikipedia revisions=23 downloaded=23
time=2026-12-25T17:42:03Z level=info event=extracted source=ecb files=1 downloaded=1
time=2026-12-25T17:42:03Z level=info event=checked lists=13 year_end_pages=10
time=2026-12-25T17:42:03Z level=info event=loaded run=1 bank=28 bank_list=13 position=260 exchange_rate=65 reported_total=67 year_end_page=10 year_end_position=200
time=2026-12-25T17:42:03Z level=info event=run_finished run=1 seconds=1.76
```

And a run that is refused. Here the list of 2018 was read from the page of December 2019, on which JPMorgan Chase has a newer figure:

```console
$ uv run largest-banks run 2> run.log; echo "exit code $?"
exit code 4
$ uv run python -m sqlite3 data/largest_banks.db "SELECT message FROM run WHERE status = 'failed'"
('revision 932867522: jpmorgan_chase has 2,727.38 but reported 2,622.53 for 2018-12-31',)
```

### Practices, and where to see them

| Practice | What it is good for | Where |
|---|---|---|
| Every page is pinned by its revision number and SHA-256 | an edit of the article changes nothing here | [`lists.toml`](src/largest_banks/reference/lists.toml), [`fetch.py`](src/largest_banks/fetch.py) |
| One module uses the network; parsing, checks and conversion are pure functions | the difficult parts are tested with small texts, without mocks | [`fetch.py`](src/largest_banks/fetch.py), [`parse.py`](src/largest_banks/parse.py), [`transform.py`](src/largest_banks/transform.py) |
| One request for all revisions, a cache, and waiting as long as the server asks | polite to the sources, and a second run works offline | [`fetch.py`](src/largest_banks/fetch.py) |
| Columns are found by their header, and nothing is guessed | the layout changed over the years: arrows next to the ranks, notes next to the names, an extra column | [`parse.py`](src/largest_banks/parse.py) |
| Two control banks must match their own reports for the date of each list | finds wrong figures and wrong dates that look plausible | [`checks.py`](src/largest_banks/checks.py), [`reported_totals.csv`](src/largest_banks/reference/reported_totals.csv) |
| All checks run before the load, and the load is one transaction | the database shows the last good run, never a half-finished one | [`pipeline.py`](src/largest_banks/pipeline.py), [`load.py`](src/largest_banks/load.py) |
| Every run replaces all rows | it can be repeated at any time and gives the same tables | [`load.py`](src/largest_banks/load.py) |
| Strict tables with keys and constraints | the database itself refuses wrong types, duplicates and unknown banks | [`schema.sql`](src/largest_banks/sql/schema.sql) |
| Runs and row counts in tables, logs as key=value, exit codes | a scheduler sees what happened and can react | [`load.py`](src/largest_banks/load.py), [`log.py`](src/largest_banks/log.py), [`cli.py`](src/largest_banks/cli.py) |
| Lists, banks and reported totals are typed data, not code | a new list is a new entry in a file | [`reference/`](src/largest_banks/reference), [`settings.py`](src/largest_banks/settings.py) |
| Files are written next to their target and then renamed | an interrupted run never leaves half a file | [`files.py`](src/largest_banks/files.py) |
| The tests use an invented world: four banks, small pages, a fake web | they need no network, and they cover every failure in the next table | [`world.py`](tests/world.py) |
| The results are committed, and a test compares this README with them | a changed number is visible in git, and the text cannot fall behind the results | [`results/`](results), [`test_readme.py`](tests/test_readme.py) |

### When something goes wrong

| What happens | What the pipeline does | Exit code |
|---|---|--:|
| Wikipedia or the ECB is busy or does not answer | makes up to 5 attempts, then stops | 3 |
| The downloaded text does not match its SHA-256 | stops | 4 |
| The table has another layout: a column is missing, the unit is not billions of dollars, a figure looks like `1.901.37` | stops and names the revision and the reason | 4 |
| The ranking is not plausible: a gap, a wrong order, an unknown bank, a figure out of range | stops and lists every problem | 4 |
| A control bank does not match its own report | stops and shows both figures | 4 |

In all these cases the tables and the result files stay as the last good run left them, and the run is logged as failed, with the reason.

### Ask your own question

The clean table is [`results/largest_banks.csv`](results/largest_banks.csv). After `make run`, the database answers other questions too. For example, when did Deutsche Bank leave the top twenty?

```console
$ uv run python -m sqlite3 data/largest_banks.db \
    "SELECT year, rank FROM position WHERE bank = 'deutsche_bank'"
(2012, 3)
(2013, 8)
(2014, 12)
(2015, 11)
(2016, 15)
(2017, 15)
(2018, 17)
```

## Limits

- Total assets show the size of a balance sheet, not the value or the health of a bank. The lists are read down to the 20th place, where the older ones stop.
- The lists do not correct for accounting rules. American banks show derivatives net, banks that use IFRS mostly do not, so American banks look smaller than they would under IFRS.
- The publisher of the ranking changes: the lists up to 2015 are from Relbanks, the later ones from S&P. China Development Bank is only in the lists of 2014 and 2015.
- Two lists are not from the end of a year: 2013 is from 30 September and 2015 from 30 June. For 2020 the page never had a complete list.
- Only the two control banks are compared with their own reports in every list. Another wrong figure passes if it is plausible.
- The history file of the ECB grows every day, so it has no checksum. If an old quote changed, the committed results would show the difference.
- The ranking at constant exchange rates is a thought experiment. It converts a whole balance sheet from the currency in which the bank reports, although large banks hold assets in many currencies.
- A bank belongs to the region of its head office. HSBC counts as European, although much of its business is in Asia.

## Data

**Rankings.** [List of largest banks](https://en.wikipedia.org/wiki/List_of_largest_banks), English Wikipedia, text by its contributors under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/deed.en). Wikipedia keeps every version of a page, so a history like this one can be read, pinned and shared. The pipeline downloads these revisions:

<!-- BEGIN generated:lists -->
| Balance sheets of | Published by | Revision of the article | Saved on |
| --- | --- | --- | --- |
| 2012-12-31 | Relbanks | [564230855](https://en.wikipedia.org/w/index.php?oldid=564230855) | 2013-07-14 |
| 2013-09-30 | Relbanks | [606903247](https://en.wikipedia.org/w/index.php?oldid=606903247) | 2014-05-03 |
| 2014-12-31 | Relbanks | [657306216](https://en.wikipedia.org/w/index.php?oldid=657306216) | 2015-04-20 |
| 2015-06-30 | Relbanks | [703875593](https://en.wikipedia.org/w/index.php?oldid=703875593) | 2016-02-08 |
| 2016-12-31 | S&P Global Market Intelligence | [799898923](https://en.wikipedia.org/w/index.php?oldid=799898923) | 2017-09-10 |
| 2017-12-31 | S&P Global Market Intelligence | [842317337](https://en.wikipedia.org/w/index.php?oldid=842317337) | 2018-05-21 |
| 2018-12-31 | S&P Global Market Intelligence | [914657457](https://en.wikipedia.org/w/index.php?oldid=914657457) | 2019-09-08 |
| 2019-12-31 | S&P Global Market Intelligence | [964017953](https://en.wikipedia.org/w/index.php?oldid=964017953) | 2020-06-23 |
| 2021-12-31 | S&P Global Market Intelligence | [1125385400](https://en.wikipedia.org/w/index.php?oldid=1125385400) | 2022-12-03 |
| 2022-12-31 | S&P Global Market Intelligence | [1160499291](https://en.wikipedia.org/w/index.php?oldid=1160499291) | 2023-06-16 |
| 2023-12-31 | S&P Global Market Intelligence | [1222925276](https://en.wikipedia.org/w/index.php?oldid=1222925276) | 2024-05-08 |
| 2024-12-31 | S&P Global Market Intelligence | [1314729650](https://en.wikipedia.org/w/index.php?oldid=1314729650) | 2025-10-02 |
| 2025-12-31 | S&P Global Market Intelligence | [1356908491](https://en.wikipedia.org/w/index.php?oldid=1356908491) | 2026-05-30 |
<!-- END generated:lists -->

Each one is the first revision that shows the list completely and without typing errors. The ten year-end pages of finding 4 are in [`lists.toml`](src/largest_banks/reference/lists.toml).

**Exchange rates.** [Euro foreign exchange reference rates](https://www.ecb.europa.eu/stats/policy_and_exchange_rates/euro_reference_exchange_rates/html/index.en.html). Source: ECB statistics. The ECB allows [free reuse](https://www.ecb.europa.eu/stats/ecb_statistics/governance_and_quality_framework/html/usage_policy.en.html) if the source is quoted. Changes: the dollar rates are calculated here from the euro rates, for the date of each list or the last working day before it.

**Reported totals.** [`reported_totals.csv`](src/largest_banks/reference/reported_totals.csv) names the source of every figure: filings with the SEC, by accession number, for JPMorgan Chase, Bank of America, Citigroup, Wells Fargo and HSBC, and the published annual or quarterly accounts of ICBC, MUFG and BNP Paribas.

## Run it

You need [uv](https://docs.astral.sh/uv/).

```bash
make setup     # install the locked dependencies
make run       # download, check and load: a few seconds; writes data/ and results/
make report    # draw the charts and fill in the tables of this README
make ci        # lint, types and tests, without the network
```

`make run` sends one request to Wikipedia and one to the ECB, and keeps the answers in `data/`.

To add a list, put its revision into [`lists.toml`](src/largest_banks/reference/lists.toml) and the totals of the two control banks into [`reported_totals.csv`](src/largest_banks/reference/reported_totals.csv). If the checksum is wrong, the error message shows the right one.

## Project structure

```
src/largest_banks/
  cli.py            the commands run and report, and the exit codes
  pipeline.py       the steps in their order, all or nothing
  fetch.py          downloads, cache, retries, checksums
  parse.py          wikitext and CSV to typed rows
  checks.py         what a list has to satisfy before it is loaded
  transform.py      names to ids, dollars to the currency of the bank
  load.py           SQLite: the tables in one transaction, and the log of runs
  results.py        asks the questions in sql/ and writes results/
  charts.py         the four charts
  readme.py         the tables in this README
  settings.py       typed access to reference/
  errors.py, files.py, log.py
  reference/        pinned revisions, banks, totals reported by the banks
  sql/              the schema, and one file for each question
tests/              an invented world: four banks, small pages, a fake web
results/            largest_banks.csv (the clean table) and results.json (the answers)
images/             the charts
```

## License

The code is available under the MIT licence, see [`LICENSE`](LICENSE). It does not cover the data. The files in `results/` and the charts are adapted from Wikipedia and stay under [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/deed.en). The exchange rates come from the ECB under its own terms, see [Data](#data).
