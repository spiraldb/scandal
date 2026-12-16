#!/usr/bin/env python3
"""Capture benchmark runs and render the selected measurements offline."""
import argparse
import csv
import json
import subprocess
from pathlib import Path

from publish import INDEX, encode, outputs, publish, selected, update
from runner import compare, run
from suites import SUITE_NAMES


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("export", help="write the selected results as JSON to stdout")
    render = commands.add_parser("render", help="refresh documentation without running benchmarks")
    render.add_argument("--check", action="store_true", help="fail on differences without writing")
    capture = commands.add_parser("run", help="capture a new run in target/benchmarks/")
    capture.add_argument("suite", choices=["smoke", *SUITE_NAMES, "publication"])
    capture.add_argument("--name", help="unique run ID (default UTC timestamp)")
    capture.add_argument("--label", help="public hardware and storage description")
    capture.add_argument("--workers", type=int, default=8, help="SQL and storage worker count")
    capture.add_argument("--iterations", type=int, help="default 5, including round one for taxi")
    capture.add_argument("--host", choices=("all", "df", "duck"), default="all")
    capture.add_argument("--queries", help="comma-separated SQL query IDs")
    capture.add_argument("--mirror", type=Path, help="local taxi files for taxi and publication")
    capture.add_argument("--dry-run", action="store_true", help="print the jobs without building or running")
    promote = commands.add_parser("publish", help="archive a completed run and update the selected suites")
    promote.add_argument("name")
    diff = commands.add_parser("compare", help="compare two compatible SQL runs as CSV")
    diff.add_argument("--base", required=True)
    diff.add_argument("--candidate", required=True)
    opts = parser.parse_args()
    try:
        if opts.command == "run":
            run(opts)
        elif opts.command == "export":
            print(encode(selected(json.loads(INDEX.read_text()))), end="")
        elif opts.command == "publish":
            publish(opts.name)
        elif opts.command == "compare":
            compare(opts.base, opts.candidate)
        else:
            update(outputs(json.loads(INDEX.read_text())), opts.check)
    except (OSError, ValueError, KeyError, csv.Error, subprocess.CalledProcessError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
