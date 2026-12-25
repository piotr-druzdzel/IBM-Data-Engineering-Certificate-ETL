import sqlite3

import pandas as pd
import pytest

from extract import parse_banks
from load import load_to_db
from queries import run_queries
from transform import add_currencies

PAGE = """
<h2><span id="Other">Other</span></h2>
<table class="wikitable"><tr><td>1</td><td>Wrong table</td><td>1</td></tr></table>
<h2><span id="Wanted">By market capitalization</span></h2>
<table class="wikitable">
  <tr><th>Rank</th><th>Bank</th><th>Cap</th></tr>
  <tr><td>1</td><td><a>First Bank</a></td><td>1,200.50\n</td></tr>
  <tr><td>2</td><td>Second Bank</td><td>300</td></tr>
</table>"""
RATES = {"GBP": 0.8, "EUR": 0.93, "INR": 82.95}


def test_parse_reads_the_table_of_the_right_section() -> None:
    banks = parse_banks(PAGE, "Wanted")
    assert banks.to_dict("list") == {"Name": ["First Bank", "Second Bank"], "MC_USD_Billion": [1200.5, 300.0]}


def test_a_changed_page_is_an_error_not_an_empty_table() -> None:
    with pytest.raises(ValueError, match="no section"):
        parse_banks("<html></html>", "Wanted")


def test_currencies_are_added_and_a_missing_rate_is_an_error() -> None:
    banks = add_currencies(parse_banks(PAGE, "Wanted"), RATES, ("GBP", "INR"))
    assert banks["MC_GBP_Billion"].tolist() == [960.4, 240.0]
    with pytest.raises(ValueError, match="PLN"):
        add_currencies(banks, RATES, ("PLN",))


def test_loading_twice_does_not_duplicate_rows() -> None:
    banks = add_currencies(parse_banks(PAGE, "Wanted"), RATES, ("GBP", "EUR", "INR"))
    connection = sqlite3.connect(":memory:")
    for _ in range(2):
        load_to_db(banks, connection, "banks")
    assert pd.read_sql("SELECT COUNT(*) AS n FROM banks", connection)["n"].item() == 2
    assert run_queries(connection, "banks")["Share of the largest bank"]["percent"].item() == 80.0
