# Oracle to DuckDB CDC Pipeline

Metadata-driven starter project for loading Oracle tables into DuckDB using:

- Full snapshot loads for initial table state
- Oracle LogMiner CDC for ongoing changes
- SCN checkpointing for restart-safe recovery
- DuckDB staging tables before final apply
- Single-column and composite primary keys
- Separate weekly, daily, snapshot, and CDC entrypoints

This project intentionally avoids the earlier reverse incremental fill approach. The recommended pattern is:

```text
1. Capture the current Oracle SCN.
2. Snapshot the source table into DuckDB.
3. Save the snapshot SCN as the CDC starting point.
4. Replay LogMiner changes from the saved SCN.
5. Advance the checkpoint only after the DuckDB transaction succeeds.
```

## Project layout

```text
oracle_duckdb_cdc_pipeline/
  config/
    tables.yaml
  docs/
    architecture.md
  scripts/
    run_snapshot.py
    run_cdc.py
    run_reference.py
    run_daily.py
  src/oracle_duckdb_cdc/
    apply.py
    checkpoint.py
    config.py
    db.py
    logminer.py
    oracle.py
    runner.py
  tests/
    test_config.py
  .env.example
  requirements.txt
```

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Configure

Copy `.env.example` to `.env` and provide your Oracle and DuckDB settings.

```bash
cp .env.example .env
```

Edit `config/tables.yaml` to list your Oracle tables, primary keys, cadence, and CDC behavior.

## Run

Initial CDC table snapshots:

```bash
PYTHONPATH=src python scripts/run_snapshot.py --group cdc_tables
```

Five-minute CDC replay:

```bash
PYTHONPATH=src python scripts/run_cdc.py --group cdc_tables
```

Weekly reference refresh:

```bash
PYTHONPATH=src python scripts/run_reference.py
```

Daily incremental/snapshot-style refresh:

```bash
PYTHONPATH=src python scripts/run_daily.py
```

## Important production notes

- The LogMiner SQL is intentionally isolated in `logminer.py`.
- The `mine_value` column extraction is generated from table metadata.
- You may need to adjust LogMiner session setup for your Oracle environment, archive log mode, dictionary source, and permissions.
- Keep checkpoints in DuckDB and advance them only after a successful transaction.
- Use staging tables for observability and safer recovery.
