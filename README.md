# ETL pipeline: the largest banks in the world

**From a web page to a clean table, a database and a chart. A small pipeline in plain Python that fails loudly when the source changes, instead of loading nonsense.**

![Bar chart of the ten largest banks by market capitalisation in 2023: JPMorgan Chase with 433 billion dollars leads Bank of America with 232 billion.](images/largest-banks.png)

```mermaid
flowchart LR
    W["One fixed revision of<br/>a Wikipedia article"] -->|extract.py| T["pandas table<br/>10 banks, USD"]
    R["exchange_rate.csv"] --> X
    T -->|transform.py| X["+ GBP, EUR, INR"]
    X -->|load.py| C["CSV"]
    X -->|load.py| D[("SQLite")]
    X -->|load.py| P["chart"]
    D -->|queries.py| Q["SQL queries"]
```

## The result

| Bank | USD bn | GBP bn | EUR bn |
|:--|--:|--:|--:|
| JPMorgan Chase | 432.9 | 346.3 | 402.6 |
| Bank of America | 231.5 | 185.2 | 215.3 |
| Industrial and Commercial Bank of China | 194.6 | 155.7 | 180.9 |
| Agricultural Bank of China | 160.7 | 128.5 | 149.4 |
| HDFC Bank | 157.9 | 126.3 | 146.9 |
| Wells Fargo | 155.9 | 124.7 | 145.0 |
| HSBC Holdings PLC | 148.9 | 119.1 | 138.5 |
| Morgan Stanley | 140.8 | 112.7 | 131.0 |
| China Construction Bank | 139.8 | 111.9 | 130.0 |
| Bank of China | 136.8 | 109.5 | 127.2 |

- **JPMorgan Chase is in a class of its own:** 23 % of the combined value of the ten, almost twice the second bank.
- **Four of the ten are Chinese, four American.** The other two are HDFC Bank from India and HSBC from the United Kingdom.

*Market capitalisation as Wikipedia listed it in September 2023.*

## What makes it robust

- **It looks for the table by the heading above it**, not by its position on the page. A missing section, a missing table or an empty table stops the run with a clear message.
- **It is polite to the source.** The page is downloaded once and kept in `data/`; when the server is busy, the request is repeated with growing pauses.
- **It reads one fixed revision of the article**, so an edit on Wikipedia cannot change the result.
- **It can run twice.** Loading replaces the table, so a second run does not duplicate rows, and a test checks that.
- **Every step is logged** with its duration by one decorator ([`progress_logging.py`](progress_logging.py)), on screen and in `ETL.log`.

## Run it

```bash
pip install -r requirements.txt     # Python 3.12 or newer
python main.py                      # writes the CSV, Banks.db, the chart and ETL.log
python -m pytest                    # the tests need no network
```

## Source

Built as a project of the *IBM Data Engineering* certificate, whose brief defines the task, the web page and the exchange rates. The data come from the Wikipedia article [List of largest banks](https://en.wikipedia.org/w/index.php?title=List_of_largest_banks&oldid=1174277585), in its revision of 7 September 2023 (text under CC BY-SA 4.0).
