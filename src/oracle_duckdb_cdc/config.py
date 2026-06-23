"""Configuration loading and validation for the Oracle -> DuckDB pipeline.

The loader is intentionally metadata-driven. Adding tables should usually mean
editing YAML, not writing new Python modules. This keeps the codebase small and
makes it safer to manage hundreds of source tables.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable

import yaml


VALID_GROUPS = {"reference_tables", "daily_tables", "cdc_tables"}


@dataclass(frozen=True)
class TableSpec:
    """Normalized table metadata used by the runners.

    Attributes:
        group: YAML group name, such as ``cdc_tables``.
        schema: Oracle schema owner.
        name: Oracle table name.
        primary_key: One or more columns that uniquely identify a row.
        batch_size: Number of source rows/events to process per batch.
        enabled: Disabled tables stay in config but are skipped by runners.
        date_col: Optional update timestamp for daily incremental strategies.
        cdc_columns: Columns extracted from LogMiner for CDC materialization.
    """

    group: str
    schema: str
    name: str
    primary_key: list[str]
    batch_size: int = 10_000
    enabled: bool = True
    date_col: str | None = None
    cdc_columns: list[str] = field(default_factory=list)

    @property
    def qualified_name(self) -> str:
        """Return an Oracle-style qualified table name."""
        return f'{self.schema}.{self.name}'

    @property
    def duckdb_name(self) -> str:
        """Return a safe DuckDB table name preserving source ownership."""
        return f'{self.schema.lower()}_{self.name.lower()}'

    @property
    def staging_snapshot_name(self) -> str:
        return f'_stg_snapshot_{self.duckdb_name}'

    @property
    def staging_cdc_name(self) -> str:
        return f'_stg_cdc_{self.duckdb_name}'


def load_table_specs(path: str | Path) -> list[TableSpec]:
    """Load and validate table specifications from YAML."""
    cfg_path = Path(path)
    with cfg_path.open("r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}

    if not isinstance(raw, dict):
        raise ValueError("tables.yaml must contain a mapping at the top level")

    unknown_groups = set(raw) - VALID_GROUPS
    if unknown_groups:
        raise ValueError(f"Unknown table groups: {sorted(unknown_groups)}")

    specs: list[TableSpec] = []
    for group, tables in raw.items():
        if tables is None:
            continue
        if not isinstance(tables, list):
            raise ValueError(f"{group} must be a list")

        for index, item in enumerate(tables):
            specs.append(_parse_table_spec(group, index, item))

    return specs


def filter_specs(specs: Iterable[TableSpec], group: str | None = None) -> list[TableSpec]:
    """Return enabled table specs, optionally limited to one group."""
    return [spec for spec in specs if spec.enabled and (group is None or spec.group == group)]


def _parse_table_spec(group: str, index: int, item: Any) -> TableSpec:
    if not isinstance(item, dict):
        raise ValueError(f"{group}[{index}] must be a mapping")

    schema = _required_str(item, group, index, "schema")
    name = _required_str(item, group, index, "name")
    primary_key = _required_pk(item, group, index)
    batch_size = int(item.get("batch_size", 10_000))
    enabled = bool(item.get("enabled", True))
    date_col = item.get("date_col")
    cdc_columns = item.get("cdc_columns") or []

    if batch_size <= 0:
        raise ValueError(f"{group}[{index}].batch_size must be positive")
    if date_col is not None and not isinstance(date_col, str):
        raise ValueError(f"{group}[{index}].date_col must be a string")
    if not isinstance(cdc_columns, list) or not all(isinstance(c, str) for c in cdc_columns):
        raise ValueError(f"{group}[{index}].cdc_columns must be a list of strings")
    if group == "cdc_tables" and not cdc_columns:
        raise ValueError(f"{group}[{index}] must define cdc_columns")

    return TableSpec(
        group=group,
        schema=schema,
        name=name,
        primary_key=primary_key,
        batch_size=batch_size,
        enabled=enabled,
        date_col=date_col,
        cdc_columns=cdc_columns,
    )


def _required_str(item: dict[str, Any], group: str, index: int, key: str) -> str:
    value = item.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{group}[{index}].{key} must be a non-empty string")
    return value.strip().upper()


def _required_pk(item: dict[str, Any], group: str, index: int) -> list[str]:
    value = item.get("primary_key")
    if isinstance(value, str) and value.strip():
        return [value.strip().upper()]
    if isinstance(value, list) and value and all(isinstance(v, str) and v.strip() for v in value):
        return [v.strip().upper() for v in value]
    raise ValueError(f"{group}[{index}].primary_key must be a string or non-empty list")
