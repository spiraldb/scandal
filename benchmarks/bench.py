#!/usr/bin/env python3
"""Render and validate the static ScanDAL benchmark pages from benchmarks/results.json."""

from __future__ import annotations

import argparse
from pathlib import Path

import pages


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)

    render_cmd = commands.add_parser(
        "render",
        help="generate docs/benchmarks.html, suite pages, and marked summary blocks from results JSON",
    )
    render_cmd.add_argument(
        "--check",
        action="store_true",
        help="fail on differences without writing files",
    )
    render_cmd.add_argument(
        "--data",
        type=Path,
        default=pages.DEFAULT_DATA,
        help="path to benchmark results JSON (default: benchmarks/results.json)",
    )
    render_cmd.add_argument(
        "--out",
        type=Path,
        default=pages.DOCS,
        help="output directory for HTML pages (default: docs/)",
    )
    render_cmd.add_argument(
        "--readme",
        type=Path,
        default=None,
        help="optional README path containing benchmark markers (defaults to README.md when --out is docs/)",
    )

    validate_cmd = commands.add_parser(
        "validate",
        help="validate the benchmark results JSON without writing HTML",
    )
    validate_cmd.add_argument(
        "--data",
        type=Path,
        default=pages.DEFAULT_DATA,
        help="path to benchmark results JSON (default: benchmarks/results.json)",
    )

    opts = parser.parse_args(argv)
    try:
        data = pages.load(opts.data)
        if opts.command == "validate":
            print(f"Valid: {len(data.records)} record(s) in {opts.data}")
            return
        files = pages.render(opts.out, data, readme=opts.readme)
        changed = pages.update(files, check=opts.check)
        for path in changed:
            print("Updated", path)
    except (OSError, ValueError, KeyError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
