"""Transform: add the market capitalisation in other currencies."""

from collections.abc import Iterable

import pandas as pd

from progress_logging import log


def read_rates(path: str) -> dict[str, float]:
    """Exchange rates as units of the currency per US dollar."""
    rates = pd.read_csv(path)
    return dict(zip(rates["Currency"], rates["Rate"], strict=True))


@log
def add_currencies(banks: pd.DataFrame, rates: dict[str, float], currencies: Iterable[str]) -> pd.DataFrame:
    missing = set(currencies) - rates.keys()
    if missing:
        raise ValueError(f"no exchange rate for {sorted(missing)}")
    return banks.assign(
        **{f"MC_{c}_Billion": (banks["MC_USD_Billion"] * rates[c]).round(2) for c in currencies}
    )
