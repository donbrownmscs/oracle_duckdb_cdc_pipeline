"""Database connection helpers.

Connections are centralized here so the operational scripts stay small and the
code has one obvious place to change credentials, connection options, or future
pooling behavior.
"""

from __future__ import annotations

import os
from pathlib import Path

import duckdb
import oracledb
from dotenv import load_dotenv


def load_environment() -> None:
    """Load a local .env file when present."""
    load_dotenv()


def connect_oracle() -> oracledb.Connection:
    """Create an Oracle connection using environment variables."""
    load_environment()
    user = os.environ["ORACLE_USER"]
    password = os.environ["ORACLE_PASSWORD"]
    dsn = os.environ["ORACLE_DSN"]
    return oracledb.connect(user=user, password=password, dsn=dsn)


def connect_duckdb() -> duckdb.DuckDBPyConnection:
    """Create a DuckDB connection and ensure the parent directory exists."""
    load_environment()
    db_path = Path(os.environ.get("DUCKDB_PATH", "./data/oracle_data.duckdb"))
    db_path.parent.mkdir(parents=True, exist_ok=True)
    return duckdb.connect(str(db_path))
