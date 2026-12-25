"""Example queries on the loaded table."""

import sqlite3

import pandas as pd

from progress_logging import log

QUERIES = {
    "Market capitalisation in pounds": "SELECT Name, MC_GBP_Billion FROM {table} LIMIT 5",
    "Average market capitalisation": "SELECT ROUND(AVG(MC_USD_Billion), 2) AS USD, "
    "ROUND(AVG(MC_GBP_Billion), 2) AS GBP, ROUND(AVG(MC_EUR_Billion), 2) AS EUR FROM {table}",
    "Share of the largest bank": "SELECT Name, ROUND(100 * MC_USD_Billion / "
    "(SELECT SUM(MC_USD_Billion) FROM {table}), 1) AS percent FROM {table} "
    "ORDER BY MC_USD_Billion DESC LIMIT 1",
}


@log
def run_queries(connection: sqlite3.Connection, table: str) -> dict[str, pd.DataFrame]:
    return {title: pd.read_sql(sql.format(table=table), connection) for title, sql in QUERIES.items()}
