"""DuckDB snapshot and CDC apply logic.

All writes go through staging tables first. This makes failed loads easier to
inspect, avoids partially applied event batches, and supports restart-safe SCN
checkpointing.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

import duckdb

from oracle_duckdb_cdc.config import TableSpec
from oracle_duckdb_cdc.logminer import CDCEvent


def quote_ident(identifier: str) -> str:
    """Return a safely quoted DuckDB identifier."""
    return '"' + identifier.replace('"', '""') + '"'


def create_or_replace_snapshot_staging(
    conn: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    columns: list[str],
) -> None:
    """Create an empty snapshot staging table with VARCHAR columns.

    DuckDB can infer richer types in later refinements. VARCHAR staging is a
    pragmatic, resilient starting point for heterogeneous Oracle schemas.
    """
    column_sql = ", ".join(f"{quote_ident(c)} VARCHAR" for c in columns)
    conn.execute(f"DROP TABLE IF EXISTS {quote_ident(spec.staging_snapshot_name)}")
    conn.execute(f"CREATE TABLE {quote_ident(spec.staging_snapshot_name)} ({column_sql})")


def insert_snapshot_rows(
    conn: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    columns: list[str],
    rows: list[tuple[Any, ...]],
) -> None:
    """Insert one fetched Oracle batch into snapshot staging."""
    placeholders = ", ".join("?" for _ in columns)
    column_sql = ", ".join(quote_ident(c) for c in columns)
    conn.executemany(
        f"INSERT INTO {quote_ident(spec.staging_snapshot_name)} ({column_sql}) VALUES ({placeholders})",
        rows,
    )


def promote_snapshot(conn: duckdb.DuckDBPyConnection, spec: TableSpec) -> None:
    """Replace the final DuckDB table with the completed snapshot staging table."""
    conn.execute(f"DROP TABLE IF EXISTS {quote_ident(spec.duckdb_name)}")
    conn.execute(
        f"CREATE TABLE {quote_ident(spec.duckdb_name)} AS "
        f"SELECT * FROM {quote_ident(spec.staging_snapshot_name)}"
    )

    # DuckDB requires a unique/primary key constraint for ON CONFLICT upserts.
    pk_cols = ", ".join(quote_ident(c) for c in spec.primary_key)
    try:
        conn.execute(
            f"ALTER TABLE {quote_ident(spec.duckdb_name)} "
            f"ADD PRIMARY KEY ({pk_cols})"
        )
    except Exception:
        # Some snapshots may contain duplicate keys due to source data quality.
        # We do not hide the issue from operations; the caller logs the failure.
        raise


def prepare_cdc_staging(conn: duckdb.DuckDBPyConnection, spec: TableSpec) -> None:
    """Create an empty CDC staging table for one event batch."""
    columns = ["_op", "_scn", "_commit_scn", "_xid"] + spec.cdc_columns
    column_sql = ", ".join(f"{quote_ident(c)} VARCHAR" for c in columns)
    conn.execute(f"DROP TABLE IF EXISTS {quote_ident(spec.staging_cdc_name)}")
    conn.execute(f"CREATE TABLE {quote_ident(spec.staging_cdc_name)} ({column_sql})")


def stage_cdc_events(
    conn: duckdb.DuckDBPyConnection,
    spec: TableSpec,
    events: Iterable[CDCEvent],
) -> int:
    """Stage CDC events and return the number of rows staged."""
    prepare_cdc_staging(conn, spec)
    columns = ["_op", "_scn", "_commit_scn", "_xid"] + spec.cdc_columns
    placeholders = ", ".join("?" for _ in columns)
    column_sql = ", ".join(quote_ident(c) for c in columns)

    rows: list[tuple[Any, ...]] = []
    for event in events:
        rows.append(
            (
                event.op,
                event.scn,
                event.commit_scn,
                event.xid,
                *[event.data.get(c) for c in spec.cdc_columns],
            )
        )

    if rows:
        conn.executemany(
            f"INSERT INTO {quote_ident(spec.staging_cdc_name)} ({column_sql}) VALUES ({placeholders})",
            rows,
        )
    return len(rows)


def apply_staged_cdc(conn: duckdb.DuckDBPyConnection, spec: TableSpec) -> None:
    """Apply staged CDC events to the final target table.

    Deletes are applied first by primary key. Inserts and updates are then
    upserted using DuckDB's ON CONFLICT support.
    """
    target = quote_ident(spec.duckdb_name)
    staging = quote_ident(spec.staging_cdc_name)
    pk_match = " AND ".join(f"t.{quote_ident(c)} = s.{quote_ident(c)}" for c in spec.primary_key)

    conn.execute(
        f"""
        DELETE FROM {target} AS t
        USING {staging} AS s
        WHERE s._op = 'D' AND {pk_match}
        """
    )

    data_columns = list(dict.fromkeys(spec.cdc_columns))
    insert_cols = ", ".join(quote_ident(c) for c in data_columns)
    select_cols = ", ".join(quote_ident(c) for c in data_columns)
    conflict_cols = ", ".join(quote_ident(c) for c in spec.primary_key)
    update_cols = [c for c in data_columns if c not in spec.primary_key]
    update_sql = ", ".join(f"{quote_ident(c)} = excluded.{quote_ident(c)}" for c in update_cols)

    if update_sql:
        conn.execute(
            f"""
            INSERT INTO {target} ({insert_cols})
            SELECT {select_cols}
            FROM {staging}
            WHERE _op IN ('I', 'U')
            ON CONFLICT ({conflict_cols}) DO UPDATE SET {update_sql}
            """
        )
    else:
        conn.execute(
            f"""
            INSERT INTO {target} ({insert_cols})
            SELECT {select_cols}
            FROM {staging}
            WHERE _op IN ('I', 'U')
            ON CONFLICT ({conflict_cols}) DO NOTHING
            """
        )
