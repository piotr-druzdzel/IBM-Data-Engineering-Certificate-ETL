"""The command line.

Exit codes: 0 all went well, 2 wrong usage, 3 a source is unavailable, 4 the data failed a
check. Anything else is a bug: it ends with a traceback and the exit code 1.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from contextlib import closing
from pathlib import Path

import httpx

from largest_banks import charts, load, log, pipeline
from largest_banks.errors import PipelineError
from largest_banks.fetch import Fetcher, new_client
from largest_banks.files import write_atomically
from largest_banks.readme import render
from largest_banks.results import write_results
from largest_banks.settings import Settings, load_settings


def main(
    argv: Sequence[str] | None = None,
    *,
    settings: Settings | None = None,
    client: httpx.Client | None = None,
) -> int:
    """Tests pass their own settings and a client that never touches the network."""
    arguments = _parser().parse_args(argv)
    log.configure()
    try:
        if arguments.command == "run":
            with client or new_client() as http:
                fetcher = Fetcher(http, cache=arguments.data / "raw")
                run(settings or load_settings(), fetcher, arguments.data, arguments.results)
        else:
            report(arguments.results, arguments.images, arguments.readme)
    except PipelineError as error:
        return error.exit_code  # the reason is already in the log
    return 0


def run(settings: Settings, fetcher: Fetcher, data: Path, results: Path) -> None:
    database = data / "largest_banks.db"
    pipeline.run(settings, fetcher, database)
    with closing(load.connect(database)) as connection:
        write_results(connection, results)


def report(results: Path, images: Path, readme: Path) -> None:
    charts.draw_all(results, images)
    write_atomically(readme, render(readme.read_text(encoding="utf-8"), results))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="largest-banks", description="How the ranking of the world's largest banks changed."
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run_command = commands.add_parser("run", help="download, check, load, answer the questions")
    run_command.add_argument("--data", type=Path, default=Path("data"), help="cache and database")
    report_command = commands.add_parser("report", help="draw the charts, fill the README tables")
    report_command.add_argument("--images", type=Path, default=Path("images"))
    report_command.add_argument("--readme", type=Path, default=Path("README.md"))
    for command in (run_command, report_command):
        command.add_argument("--results", type=Path, default=Path("results"))
    return parser
