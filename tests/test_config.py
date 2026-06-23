from pathlib import Path

import pytest

from oracle_duckdb_cdc.config import filter_specs, load_table_specs


def test_load_table_specs(tmp_path: Path):
    cfg = tmp_path / "tables.yaml"
    cfg.write_text(
        """
cdc_tables:
  - schema: ODS
    name: MFGORDERS
    primary_key:
      - MFGORDERID
      - LINE_ID
    cdc_columns:
      - MFGORDERID
      - LINE_ID
      - STATUS
""",
        encoding="utf-8",
    )

    specs = load_table_specs(cfg)
    assert len(specs) == 1
    assert specs[0].schema == "SALES"
    assert specs[0].name == "ORDERS"
    assert specs[0].primary_key == ["ORDER_ID", "LINE_ID"]
    assert specs[0].duckdb_name == "sales_orders"


def test_cdc_requires_columns(tmp_path: Path):
    cfg = tmp_path / "tables.yaml"
    cfg.write_text(
        """
cdc_tables:
  - schema: SALES
    name: ORDERS
    primary_key: ORDER_ID
""",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="cdc_columns"):
        load_table_specs(cfg)


def test_filter_specs_skips_disabled(tmp_path: Path):
    cfg = tmp_path / "tables.yaml"
    cfg.write_text(
        """
reference_tables:
  - schema: HR
    name: COUNTRIES
    primary_key: COUNTRY_ID
    enabled: false
  - schema: HR
    name: CURRENCIES
    primary_key: CURRENCY_ID
    enabled: true
""",
        encoding="utf-8",
    )

    specs = load_table_specs(cfg)
    enabled = filter_specs(specs, "reference_tables")
    assert [s.name for s in enabled] == ["CURRENCIES"]
