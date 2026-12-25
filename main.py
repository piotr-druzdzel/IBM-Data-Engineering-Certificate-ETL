"""Run the pipeline: web page -> pandas -> CSV, SQLite and a chart."""

import logging
import sqlite3
from contextlib import closing
from pathlib import Path

import config
from extract import download, parse_banks
from load import draw_chart, load_to_csv, load_to_db
from queries import run_queries
from transform import add_currencies, read_rates


def main() -> None:
    logging.basicConfig(
        format="%(asctime)s %(levelname)s %(message)s",
        level=logging.INFO,
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.FileHandler(config.LOG_FILE), logging.StreamHandler()],
    )
    banks = parse_banks(download(config.URL, Path(config.PAGE_CACHE), config.USER_AGENT), config.SECTION_ID)
    banks = add_currencies(banks, read_rates(config.RATES_FILE), config.CURRENCIES)

    load_to_csv(banks, config.CSV_FILE)
    Path(config.CHART_FILE).parent.mkdir(exist_ok=True)
    draw_chart(banks, config.CHART_FILE)
    with closing(sqlite3.connect(config.DB_FILE)) as connection:
        load_to_db(banks, connection, config.TABLE_NAME)
        for title, result in run_queries(connection, config.TABLE_NAME).items():
            print(f"\n{title}\n{result.to_string(index=False)}")


if __name__ == "__main__":
    main()
