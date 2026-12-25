"""The four charts of the README, drawn from the result files."""

from __future__ import annotations

import io
from collections import defaultdict
from collections.abc import Mapping, Sequence
from itertools import pairwise
from pathlib import Path
from typing import Any

from matplotlib.axes import Axes
from matplotlib.figure import Figure
from matplotlib.patches import Rectangle

from largest_banks.files import write_atomically
from largest_banks.results import Rows, read_results

INK, MUTED, GREY, GRID, CELL = "#191919", "#666666", "#9c9c9c", "#e7e7e7", "#efefef"
ORANGE, BLUE, AQUA = "#f47230", "#257de0", "#00b894"

# The lines of all regions cross, so each pair of these colours has to stay apart for
# colour-blind readers too. That is why the fourth region is a dark grey.
REGIONS = {"China": ORANGE, "Europe": BLUE, "Japan": AQUA, "United States": MUTED}

LOWER = 11  # one row under the top ten, for every bank that is not in it


def draw_all(results: Path, images: Path) -> None:
    table, answers = read_results(results)
    figures = {
        "ranking": ranking(table),
        "regions": regions(answers["regions"]),
        "constant-rates": constant_rates(answers["constant_rates"]),
        "page-drift": page_drift(answers["page_drift"], answers["page_changes"]),
    }
    for name, figure in figures.items():
        buffer = io.BytesIO()
        figure.savefig(buffer, format="png", metadata={"Software": None})
        write_atomically(images / f"{name}.png", buffer.getvalue())


def ranking(table: Rows) -> Figure:
    """A bump chart: the places of every bank that was ever in the top ten."""
    figure, axes = _canvas(
        (11, 6.8),
        (0.205, 0.07, 0.565, 0.755),
        "China's four big state banks took the top; Europe and Japan moved down",
        "The ten largest banks by total assets in US dollars, at the end of each year"
        " (2013: September, 2015: June, 2020: no list)",
    )
    years = sorted({row["year"] for row in table})
    first, last = years[0], years[-1]
    region = {row["bank"]: row["region"] for row in table}
    ranks: dict[str, dict[int, int]] = defaultdict(dict)
    for row in table:
        ranks[row["bank"]][row["year"]] = row["rank"]

    for bank, by_year in ranks.items():
        places = {year: min(by_year.get(year, LOWER), LOWER) for year in years}
        top = [year for year in years if places[year] < LOWER]
        if not top:
            continue
        colour = REGIONS[region[bank]]
        _lines(axes, places, colour)
        _dots(axes, top, [places[year] for year in top], colour)
        if places[first] < LOWER:
            _place_and_name(axes, (first, -1), places[first], bank)
        if by_year.get(last, LOWER + 1) <= LOWER:
            _place_and_name(axes, (last, 1), by_year[last], bank)
        if len(top) == 1 and first < top[0] < last:
            _text(axes, top[0], places[top[0]] - 0.3, bank, ha="center", color=MUTED)

    axes.axhline(LOWER - 0.5, color=GRID, linewidth=1)
    _text(axes, first - 0.25, LOWER, "below the top ten", ha="right", color=MUTED)
    axes.set(xlim=(first - 0.1, last + 0.1), ylim=(LOWER + 0.2, 0.6), yticks=[])
    axes.set_xticks(range(first, last + 1))
    for number, (name, colour) in enumerate(REGIONS.items()):
        x = first + 2.7 * number
        _dots(axes, [x], [0], colour)
        _text(axes, x + 0.3, 0, name)
    return figure


def regions(rows: Rows) -> Figure:
    """Lines: the share of each region in the assets of the twenty largest banks."""
    years = sorted({row["year"] for row in rows})
    first, last = years[0], years[-1]
    share = {(row["region"], row["year"]): row["share_percent"] for row in rows}
    banks = {(row["region"], row["year"]): row["banks"] for row in rows}
    figure, axes = _canvas(
        (11, 5.6),
        (0.06, 0.08, 0.70, 0.76),
        f"China's share rose from {share['China', first]:.0f}% to {share['China', last]:.0f}%,"
        f" Europe's fell from {share['Europe', first]:.0f}% to {share['Europe', last]:.0f}%",
        "Share of each region in the total assets of the twenty largest banks, in percent",
    )
    for region, colour in REGIONS.items():
        by_year = {year: share[region, year] for year in years}
        end = by_year[last]
        _lines(axes, by_year, colour)
        _dots(axes, [first, last], [by_year[first], end], colour)
        _text(axes, last + 0.35, end + 0.9, f"{region}  {end:.0f}%", fontweight="bold")
        then = f"{banks[region, last]} of the 20 banks, {banks[region, first]} in {first}"
        _text(axes, last + 0.35, end - 1.3, then, color=MUTED, fontsize=9.5)
    axes.set(xlim=(first - 0.2, last + 0.2), ylim=(0, 54))
    axes.set_xticks(range(first, last + 1))
    axes.set_yticks(range(0, 51, 10))
    axes.tick_params(axis="x", pad=8)
    axes.grid(axis="y", color=GRID, linewidth=1)
    return figure


def constant_rates(rows: Rows) -> Figure:
    """A slope chart: the last ranking in dollars, and again at the first exchange rates."""
    figure, axes = _canvas(
        (11, 7.4),
        (0.32, 0.02, 0.36, 0.84),
        "At the exchange rates of 2012, three Japanese banks would be in the top ten",
        "The twenty largest banks at the end of 2025. The balance sheets are the same on both"
        " sides, only the exchange rates differ.",
    )
    for row in rows:
        japan = row["region"] == "Japan"
        colour, width, size, weight = (AQUA, 2.6, 66, "bold") if japan else (GREY, 1.2, 34, None)
        places = row["rank"], row["rank_at_first_rates"]
        axes.plot((0, 1), places, color=colour, linewidth=width, zorder=3 if japan else 2)
        _dots(axes, (0, 1), places, colour, size)
        for x, side in ((0, -1), (1, 1)):
            _place_and_name(axes, (x, side), places[x], row["name"], 0.16, fontweight=weight)
    axes.axhline(10.5, color=MUTED, linewidth=1.2, linestyle=(0, (5, 3)), zorder=1)
    _text(axes, 0.33, 10.2, "top ten", ha="center", color=MUTED, fontsize=9.5)
    _text(axes, -0.04, 0, "In US dollars, as published", ha="right", color=MUTED)
    _text(axes, 1.04, 0, "At the rates of 31 December 2012", color=MUTED)
    axes.set(xlim=(0, 1), ylim=(20.6, 0))
    axes.set_axis_off()
    return figure


def page_drift(pages: Rows, changes: Rows) -> Figure:
    """A grid: which figures in the top ten were no longer those of the list."""
    figure, axes = _canvas(
        (11, 5.8),
        (0.06, 0.115, 0.92, 0.70),
        "The page drifts: in four of ten years its top ten no longer matched its source",
        "Each column is the last version of the page in that year (2026: 15 December)."
        " Orange: a figure that is not the one in the cited list.",
    )
    short = {"China Construction Bank": "CCB", "Agricultural Bank of China": "ABC"}
    change = {(row["year"], row["rank"]): row for row in changes}
    for x, page in enumerate(pages):
        year, list_year = page["year"], int(page["balance_sheet_date"][:4])
        _text(axes, x + 0.5, 0.7, str(year), ha="center")
        for place in range(1, 11):
            row = change.get((year, place))
            colour = ORANGE if row else CELL
            axes.add_patch(Rectangle((x + 0.03, place + 0.05), 0.94, 0.9, facecolor=colour))
            if row:
                name = short.get(row["name"], row["name"].removesuffix(" Chase"))
                text = f"{name}\n{row['change_percent']:+.1f}%"
                _text(axes, x + 0.5, place + 0.5, text, ha="center", fontsize=8.5)
        outdated = year - list_year > 1
        note = f"{'still the ' if outdated else ''}list\nof {list_year}"
        style = {"color": INK, "fontweight": "bold"} if outdated else {"color": MUTED}
        _text(axes, x + 0.5, 11.6, note, ha="center", fontsize=9.5, **style)
    for place in range(1, 11):
        _text(axes, -0.1, place + 0.5, str(place), ha="right", color=MUTED)
    axes.set(xlim=(0, len(pages)), ylim=(11, 1))
    axes.set_axis_off()
    return figure


def _canvas(
    size: tuple[float, float], place: tuple[float, float, float, float], title: str, subtitle: str
) -> tuple[Figure, Axes]:
    """A white figure with a title that states the finding, and one plain pair of axes."""
    figure = Figure(figsize=size, dpi=150, facecolor="white")
    axes = figure.add_axes(place)
    axes.spines[:].set_visible(False)
    axes.tick_params(length=0, labelsize=10, labelcolor=MUTED)
    axes.set_axisbelow(True)
    top = 1 - 0.18 / size[1]
    figure.text(0.02, top, title, fontsize=15, fontweight="bold", color=INK, va="top")
    figure.text(0.02, top - 0.35 / size[1], subtitle, fontsize=10.5, color=MUTED, va="top")
    return figure, axes


def _lines(axes: Axes, points: Mapping[int, float], colour: str) -> None:
    """One segment between two lists: dotted across a missing year, faint below the top ten."""
    for (x1, y1), (x2, y2) in pairwise(points.items()):
        if y1 == y2 == LOWER:
            continue
        style = "-" if x2 - x1 == 1 else (0, (1, 1.6))
        faint = 0.4 if LOWER in (y1, y2) else 1
        axes.plot((x1, x2), (y1, y2), color=colour, linewidth=2.2, linestyle=style, alpha=faint)


def _dots(
    axes: Axes, x: Sequence[float], y: Sequence[float], colour: str, size: float = 62
) -> None:
    axes.scatter(x, y, s=size, color=colour, edgecolor="white", zorder=4, clip_on=False)


def _text(axes: Axes, x: float, y: float, text: str, **style: Any) -> None:
    axes.text(x, y, text, **{"va": "center", "fontsize": 10.5, "color": INK, **style})


def _place_and_name(
    axes: Axes, end: tuple[float, int], place: int, name: str, scale: float = 1.0, **style: Any
) -> None:
    """A place and a name at one end of the chart. `end`: where, and -1 for left or 1 for right."""
    x, side = end
    style = {"color": MUTED if scale == 1 and place > 10 else INK, **style}
    _text(axes, x + side * 0.42 * scale, place, str(place), ha="center", **style)
    _text(axes, x + side * 0.75 * scale, place, name, ha="left" if side > 0 else "right", **style)
