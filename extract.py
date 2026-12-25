"""Extract: read the table of the largest banks from a web page."""

from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup
from requests.adapters import HTTPAdapter
from urllib3.util import Retry

from progress_logging import log


@log
def download(url: str, cache: Path, user_agent: str) -> str:
    """Return the page, from the local copy when there is one.

    The request says who is asking, and a busy answer (429, 5xx) is retried with growing pauses.
    """
    if not cache.exists():
        session = requests.Session()
        retry = Retry(total=5, backoff_factor=4, status_forcelist=(429, 500, 502, 503, 504))
        session.mount("https://", HTTPAdapter(max_retries=retry))
        response = session.get(url, headers={"User-Agent": user_agent}, timeout=60)
        response.raise_for_status()
        cache.parent.mkdir(parents=True, exist_ok=True)
        cache.write_bytes(response.content)
    return cache.read_text(encoding="utf-8")


@log
def parse_banks(html: str, section_id: str) -> pd.DataFrame:
    """Return the first table under the given section as the columns Name and MC_USD_Billion."""
    soup = BeautifulSoup(html, "html.parser")
    heading = soup.find(id=section_id)
    if heading is None:
        raise ValueError(f"no section '{section_id}' on the page")
    table = heading.find_next("table", class_="wikitable")
    if table is None:
        raise ValueError(f"no table under '{section_id}'")
    rows = []
    for row in table.find_all("tr"):
        cells = [cell.get_text(strip=True) for cell in row.find_all("td")]
        if len(cells) >= 3:  # the header row has no <td> cells
            rows.append((cells[1], float(cells[2].replace(",", ""))))
    if not rows:
        raise ValueError(f"the table under '{section_id}' is empty")
    return pd.DataFrame(rows, columns=["Name", "MC_USD_Billion"])
