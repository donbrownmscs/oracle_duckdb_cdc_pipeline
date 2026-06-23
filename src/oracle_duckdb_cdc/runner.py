"""Pipeline orchestration.

The runner coordinates Oracle extraction, DuckDB staging, final table apply,
and SCN checkpointing. Table-specific details belong in YAML; source-specific
LogMiner details belong in logminer.py.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable
from typing import TypeVar

from oracle_duckdb_cdc import apply
from oracle_duckdb_cdc.checkpoint import (
    get_checkpoint,
    mark_failed,
    mark_started,
    mark_success,
)
from oracle_duckdb_cdc.config import TableSpec, filter_specs, load_table_specs
from oracle_duckdb_cdc.db import connect_duckdb, connect_oracle
from oracle_duckdb_cdc.logminer import LogMinerCDCReader
from oracle_duckdb_cdc.oracle import get_current_scn, iter_snapshot_batches

LOG = logging.getLogger("oracle_duckdb_cdc")
T = TypeVar("T")


def configure_logging() -> None:
    """Configure consistent console logging for script entrypoints."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )


def run_with_retries(work: Callable[[], T], *, attempts: int = 3, base_sleep: float = 2.0) -> T:
    """Run one table operation with conservative retry/backoff."""
    last_error: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            return work()
        except Exception as exc:  # pragma: no cover - exercised in integration runs
            last_error = exc
            LOG.exception("Attempt %s/%s failed", attempt, attempts)
            if attempt < attempts:
                time.sleep(base_sleep * attempt)
    assert last_error is not None
    raise last_error


def run_snapshot_group(config_path: str, group: str = "cdc_tables") -> None:
    """Run initial snapshots for a group and set each CDC checkpoint SCN."""
    configure_logging()
    specs = filter_specs(load_table_specs(config_path), group)
    with connect_oracle() as ora_conn, connect_duckdb() as duck_conn:
        for spec in specs:
            run_with_retries(lambda spec=spec: snapshot_one_table(ora_conn, duck_conn, spec))


def run_reference_refresh(config_path: str) -> None:
    """Refresh weekly reference tables using full snapshot replacement."""
    run_snapshot_group(config_path, "reference_tables")


def run_daily_refresh(config_path: str) -> None:
    """Refresh daily tables.

    This starter uses full replacement for daily tables. If a table has a truly
    reliable update timestamp, this function is the right place to add a
    timestamp-incremental merge path.
    """
    run_snapshot_group(config_path, "daily_tables")


def run_cdc_group(config_path: str, group: str = "cdc_tables") -> None:
    """Replay LogMiner changes for all enabled CDC tables in a group."""
    configure_logging()
    specs = filter_specs(load_table_specs(config_path), group)
    with connect_oracle() as ora_conn, connect_duckdb() as duck_conn:
        end_scn = get_current_scn(ora_conn)
        reader = LogMinerCDCReader(ora_conn)
        for spec in specs:
            run_with_retries(lambda spec=spec: cdc_one_table(duck_conn, reader, spec, end_scn))


def snapshot_one_table(ora_conn, duck_conn, spec: TableSpec) -> None:
    """Snapshot one Oracle table into DuckDB and checkpoint the snapshot SCN."""
    LOG.info("Snapshot starting for %s", spec.qualified_name)
    snapshot_scn = get_current_scn(ora_conn)
    mark_started(duck_conn, spec.schema, spec.name)

    try:
        first_batch = True
        total_rows = 0
        duck_conn.begin()
        for columns, rows in iter_snapshot_batches(ora_conn, spec):
            if first_batch:
                apply.create_or_replace_snapshot_staging(duck_conn, spec, columns)
                first_batch = False
            apply.insert_snapshot_rows(duck_conn, spec, columns, rows)
            total_rows += len(rows)

        if first_batch:
            # Empty source table. Use configured CDC columns as the final shape
            # when available; otherwise use PK columns only.
            columns = spec.cdc_columns or spec.primary_key
            apply.create_or_replace_snapshot_staging(duck_conn, spec, columns)

        apply.promote_snapshot(duck_conn, spec)
        mark_success(duck_conn, spec.schema, spec.name, snapshot_scn)
        duck_conn.commit()
        LOG.info("Snapshot completed for %s rows=%s scn=%s", spec.qualified_name, total_rows, snapshot_scn)
    except Exception as exc:
        duck_conn.rollback()
        mark_failed(duck_conn, spec.schema, spec.name, exc)
        LOG.exception("Snapshot failed for %s", spec.qualified_name)
        raise


def cdc_one_table(duck_conn, reader: LogMinerCDCReader, spec: TableSpec, end_scn: int) -> None:
    """Replay CDC for one table from its checkpoint through end_scn."""
    checkpoint = get_checkpoint(duck_conn, spec.schema, spec.name)
    if checkpoint.last_successful_scn is None:
        raise RuntimeError(
            f"No checkpoint found for {spec.qualified_name}. Run the snapshot entrypoint first."
        )

    start_scn = int(checkpoint.last_successful_scn)
    if start_scn >= end_scn:
        LOG.info("No CDC work for %s; checkpoint=%s end_scn=%s", spec.qualified_name, start_scn, end_scn)
        return

    LOG.info("CDC starting for %s start_scn=%s end_scn=%s", spec.qualified_name, start_scn, end_scn)
    mark_started(duck_conn, spec.schema, spec.name)

    try:
        duck_conn.begin()
        events = reader.changes(spec, start_scn=start_scn, end_scn=end_scn)
        staged_count = apply.stage_cdc_events(duck_conn, spec, events)
        if staged_count:
            apply.apply_staged_cdc(duck_conn, spec)
        mark_success(duck_conn, spec.schema, spec.name, end_scn)
        duck_conn.commit()
        LOG.info("CDC completed for %s events=%s end_scn=%s", spec.qualified_name, staged_count, end_scn)
    except Exception as exc:
        duck_conn.rollback()
        mark_failed(duck_conn, spec.schema, spec.name, exc)
        LOG.exception("CDC failed for %s", spec.qualified_name)
        raise
