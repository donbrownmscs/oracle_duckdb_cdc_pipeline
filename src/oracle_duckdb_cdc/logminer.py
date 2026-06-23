"""LogMiner CDC reader.

This module keeps Oracle LogMiner details away from the orchestration and
DuckDB apply layers. Most production tuning and environment-specific behavior
should stay here.

Important assumptions:
- Supplemental logging is enabled for the relevant tables.
- The Oracle user can execute DBMS_LOGMNR and query V$LOGMNR_CONTENTS.
- The source table metadata lists all columns needed to reconstruct final rows.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Iterator

import oracledb

from oracle_duckdb_cdc.config import TableSpec


@dataclass(frozen=True)
class CDCEvent:
    """Normalized change event consumed by the DuckDB apply layer."""

    op: str  # I, U, D
    schema: str
    table: str
    pk: dict[str, Any]
    data: dict[str, Any]
    scn: int
    commit_scn: int
    xid: str


class LogMinerCDCReader:
    """Small adapter around Oracle LogMiner.

    The public method returns CDCEvent objects. Internally, this class uses
    DBMS_LOGMNR.MINE_VALUE to avoid brittle SQL_REDO string parsing.
    """

    def __init__(self, conn: oracledb.Connection):
        self.conn = conn

    def start_session(self, start_scn: int, end_scn: int) -> None:
        """Start a LogMiner session for an SCN range.

        You may need to adjust options for your Oracle version and dictionary
        strategy. Many environments use DICT_FROM_ONLINE_CATALOG; others need a
        dictionary in redo logs or a flat-file dictionary.
        """
        with self.conn.cursor() as cur:
            cur.callproc(
                "DBMS_LOGMNR.START_LOGMNR",
                keywordParameters={
                    "STARTSCN": start_scn,
                    "ENDSCN": end_scn,
                    "OPTIONS": 0x00000800,  # DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG; verify in your DB version.
                },
            )

    def end_session(self) -> None:
        """End the current LogMiner session."""
        with self.conn.cursor() as cur:
            cur.callproc("DBMS_LOGMNR.END_LOGMNR")

    def changes(self, spec: TableSpec, start_scn: int, end_scn: int) -> Iterator[CDCEvent]:
        """Yield committed CDC events for one table in SCN order."""
        self.start_session(start_scn, end_scn)
        try:
            sql = self._build_logminer_sql(spec)
            with self.conn.cursor() as cur:
                cur.execute(sql, schema=spec.schema, table=spec.name, start_scn=start_scn, end_scn=end_scn)
                column_names = [d[0].lower() for d in cur.description]
                for row in cur:
                    record = dict(zip(column_names, row))
                    event = self._map_record(spec, record)
                    if event is not None:
                        yield event
        finally:
            self.end_session()

    def _build_logminer_sql(self, spec: TableSpec) -> str:
        """Build a LogMiner query using MINE_VALUE for configured columns."""
        value_exprs: list[str] = []
        for column in spec.cdc_columns:
            qualified = f'{spec.schema}.{spec.name}.{column}'
            alias = f'col_{column.lower()}'
            value_exprs.append(
                f"DBMS_LOGMNR.MINE_VALUE(REDO_VALUE, '{qualified}') AS {alias}"
            )

        selected_values = ",\n            ".join(value_exprs)
        if selected_values:
            selected_values = ",\n            " + selected_values

        return f"""
        SELECT
            OPERATION,
            SEG_OWNER,
            SEG_NAME,
            SCN,
            NVL(COMMIT_SCN, SCN) AS COMMIT_SCN,
            XIDUSN || '.' || XIDSLT || '.' || XIDSQN AS XID
            {selected_values}
        FROM V$LOGMNR_CONTENTS
        WHERE SEG_OWNER = :schema
          AND SEG_NAME = :table
          AND SCN > :start_scn
          AND SCN <= :end_scn
          AND OPERATION IN ('INSERT', 'UPDATE', 'DELETE')
        ORDER BY NVL(COMMIT_SCN, SCN), SCN
        """

    def _map_record(self, spec: TableSpec, record: dict[str, Any]) -> CDCEvent | None:
        """Convert a LogMiner row into the internal CDCEvent format."""
        op_map = {"INSERT": "I", "UPDATE": "U", "DELETE": "D"}
        operation = op_map.get(str(record["operation"]).upper())
        if operation is None:
            return None

        data: dict[str, Any] = {}
        for column in spec.cdc_columns:
            data[column] = record.get(f"col_{column.lower()}")

        pk = {column: data.get(column) for column in spec.primary_key}
        missing_pk = [column for column, value in pk.items() if value is None]
        if missing_pk:
            raise ValueError(
                f"CDC event for {spec.qualified_name} is missing PK values: {missing_pk}. "
                "Verify supplemental logging and cdc_columns."
            )

        # Deletes only require the primary key downstream. Keeping data populated
        # is still useful for diagnostics and future audit tables.
        return CDCEvent(
            op=operation,
            schema=spec.schema,
            table=spec.name,
            pk=pk,
            data=data,
            scn=int(record["scn"]),
            commit_scn=int(record["commit_scn"]),
            xid=str(record["xid"]),
        )
