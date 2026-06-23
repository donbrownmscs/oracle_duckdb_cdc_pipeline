"""Oracle extraction helpers for snapshot-style loads."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import oracledb

from oracle_duckdb_cdc.config import TableSpec


def get_current_scn(conn: oracledb.Connection) -> int:
    """Return Oracle's current database SCN.

    Capture this before a snapshot so CDC can later replay changes from a known
    point in the redo stream.
    """
    with conn.cursor() as cur:
        cur.execute("SELECT CURRENT_SCN FROM V$DATABASE")
        row = cur.fetchone()
        if row is None:
            raise RuntimeError("Unable to read CURRENT_SCN from V$DATABASE")
        return int(row[0])


def iter_snapshot_batches(
    conn: oracledb.Connection,
    spec: TableSpec,
) -> Iterator[tuple[list[str], list[tuple[Any, ...]]]]:
    """Yield source rows in batches for a table snapshot.

    This function deliberately performs a straightforward snapshot. The earlier
    reverse incremental backfill approach is unnecessary when LogMiner SCNs are
    used for ongoing change capture.
    """
    sql = f'SELECT * FROM "{spec.schema}"."{spec.name}"'
    with conn.cursor() as cur:
        cur.arraysize = spec.batch_size
        cur.execute(sql)
        columns = [description[0] for description in cur.description]
        while True:
            rows = cur.fetchmany(spec.batch_size)
            if not rows:
                break
            yield columns, rows
