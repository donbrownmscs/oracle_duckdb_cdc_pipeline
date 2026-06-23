"""SCN checkpoint persistence.

CDC recovery depends on explicit SCN tracking. The loader only advances a
checkpoint after the DuckDB transaction that applied the corresponding changes
has committed successfully.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

import duckdb


CHECKPOINT_TABLE = "_etl_cdc_checkpoints"
RUN_LOG_TABLE = "_etl_run_log"


@dataclass(frozen=True)
class Checkpoint:
    schema: str
    table: str
    last_successful_scn: int | None


def ensure_metadata_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Create checkpoint and run-log tables if they do not exist."""
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {CHECKPOINT_TABLE} (
            schema_name VARCHAR NOT NULL,
            table_name VARCHAR NOT NULL,
            last_successful_scn BIGINT,
            last_started_at TIMESTAMP,
            last_completed_at TIMESTAMP,
            status VARCHAR,
            error_message VARCHAR,
            PRIMARY KEY (schema_name, table_name)
        )
        """
    )
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RUN_LOG_TABLE} (
            run_id VARCHAR,
            schema_name VARCHAR,
            table_name VARCHAR,
            phase VARCHAR,
            started_at TIMESTAMP,
            completed_at TIMESTAMP,
            status VARCHAR,
            start_scn BIGINT,
            end_scn BIGINT,
            inserted_rows BIGINT,
            updated_rows BIGINT,
            deleted_rows BIGINT,
            error_message VARCHAR
        )
        """
    )


def get_checkpoint(conn: duckdb.DuckDBPyConnection, schema: str, table: str) -> Checkpoint:
    """Return the last successful SCN for a source table."""
    ensure_metadata_tables(conn)
    row = conn.execute(
        f"""
        SELECT last_successful_scn
        FROM {CHECKPOINT_TABLE}
        WHERE schema_name = ? AND table_name = ?
        """,
        [schema.upper(), table.upper()],
    ).fetchone()
    return Checkpoint(schema.upper(), table.upper(), row[0] if row else None)


def mark_started(conn: duckdb.DuckDBPyConnection, schema: str, table: str) -> None:
    """Mark a table run as started without advancing its SCN."""
    ensure_metadata_tables(conn)
    now = _utc_now()
    conn.execute(
        f"""
        INSERT INTO {CHECKPOINT_TABLE}
            (schema_name, table_name, last_successful_scn, last_started_at, last_completed_at, status, error_message)
        VALUES (?, ?, NULL, ?, NULL, 'RUNNING', NULL)
        ON CONFLICT (schema_name, table_name) DO UPDATE SET
            last_started_at = excluded.last_started_at,
            status = 'RUNNING',
            error_message = NULL
        """,
        [schema.upper(), table.upper(), now],
    )


def mark_success(conn: duckdb.DuckDBPyConnection, schema: str, table: str, scn: int) -> None:
    """Persist the final successful SCN for a table."""
    ensure_metadata_tables(conn)
    now = _utc_now()
    conn.execute(
        f"""
        INSERT INTO {CHECKPOINT_TABLE}
            (schema_name, table_name, last_successful_scn, last_started_at, last_completed_at, status, error_message)
        VALUES (?, ?, ?, ?, ?, 'SUCCESS', NULL)
        ON CONFLICT (schema_name, table_name) DO UPDATE SET
            last_successful_scn = excluded.last_successful_scn,
            last_completed_at = excluded.last_completed_at,
            status = 'SUCCESS',
            error_message = NULL
        """,
        [schema.upper(), table.upper(), scn, now, now],
    )


def mark_failed(conn: duckdb.DuckDBPyConnection, schema: str, table: str, error: Exception) -> None:
    """Record a table failure without changing the checkpoint SCN."""
    ensure_metadata_tables(conn)
    conn.execute(
        f"""
        UPDATE {CHECKPOINT_TABLE}
        SET status = 'FAILED', error_message = ?
        WHERE schema_name = ? AND table_name = ?
        """,
        [str(error)[:2000], schema.upper(), table.upper()],
    )


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)
