"""Load: write the table to a CSV file, a SQLite database and a chart."""

import sqlite3

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from progress_logging import log


@log
def load_to_csv(banks: pd.DataFrame, path: str) -> None:
    banks.to_csv(path, index=False)


@log
def load_to_db(banks: pd.DataFrame, connection: sqlite3.Connection, table: str) -> None:
    """Replace the table, so running the pipeline twice does not duplicate rows."""
    banks.to_sql(table, connection, if_exists="replace", index=False)


@log
def draw_chart(banks: pd.DataFrame, path: str) -> None:
    ordered = banks.sort_values("MC_USD_Billion")
    top = ordered["MC_USD_Billion"].max()
    fig, ax = plt.subplots(figsize=(9, 4.6))
    ax.barh(
        ordered["Name"],
        ordered["MC_USD_Billion"],
        height=0.65,
        color=["#f47230" if v == top else "#257de0" for v in ordered["MC_USD_Billion"]],
    )
    for i, value in enumerate(ordered["MC_USD_Billion"]):
        ax.text(value + 4, i, f"{value:,.0f}", va="center", color="#191919")
    ax.set_title(
        "The largest banks in the world by market capitalisation, 2023",
        loc="left",
        fontweight="bold",
        fontsize=12,
        x=-0.42,
    )
    ax.set_xlabel("billion US dollars", color="#666666")
    ax.spines[["top", "right", "left"]].set_visible(False)
    ax.tick_params(left=False, colors="#666666")
    ax.set_xlim(0, top * 1.08)
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
