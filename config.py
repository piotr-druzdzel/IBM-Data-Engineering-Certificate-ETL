"""Settings of the pipeline."""

# A link to one revision of the article never changes, so every run extracts the same table.
URL = "https://en.wikipedia.org/w/index.php?title=List_of_largest_banks&oldid=1174277585"
USER_AGENT = "largest-banks-etl/1.0 (python-requests)"
SECTION_ID = "By_market_capitalization"
PAGE_CACHE = "data/largest-banks.html"

RATES_FILE = "exchange_rate.csv"
CSV_FILE = "Largest_banks_data.csv"
DB_FILE = "Banks.db"
LOG_FILE = "ETL.log"
CHART_FILE = "images/largest-banks.png"
TABLE_NAME = "Largest_banks"
CURRENCIES = ("GBP", "EUR", "INR")
