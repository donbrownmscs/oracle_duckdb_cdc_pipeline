#!/usr/bin/env python3
"""Run initial snapshot loads for a configured table group."""

import argparse

from oracle_duckdb_cdc.runner import run_snapshot_group


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="config/tables.yaml")
    parser.add_argument("--group", default="cdc_tables")
    args = parser.parse_args()
    run_snapshot_group(args.config, args.group)


if __name__ == "__main__":
    main()
