#!/usr/bin/env python3
"""Run daily table refreshes."""

import argparse

from oracle_duckdb_cdc.runner import run_daily_refresh


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/tables.yaml")
    args = parser.parse_args()
    run_daily_refresh(args.config)


if __name__ == "__main__":
    main()
