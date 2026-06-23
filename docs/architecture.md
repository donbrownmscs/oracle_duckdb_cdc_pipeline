# Architecture

## Design decision

This project does **not** use reverse incremental fill. CDC with SCN checkpoints is a cleaner recovery model.

## Snapshot phase

```text
Oracle CURRENT_SCN
   ↓
Oracle SELECT * snapshot
   ↓
DuckDB snapshot staging table
   ↓
DuckDB final table replacement
   ↓
Checkpoint saved at snapshot SCN
```

The snapshot SCN is captured before the load. After the snapshot succeeds, LogMiner replay starts from that SCN.

## CDC phase

```text
Read table checkpoint SCN
   ↓
Capture current Oracle SCN as end_scn
   ↓
Query V$LOGMNR_CONTENTS for start_scn < SCN <= end_scn
   ↓
Stage CDC events in DuckDB
   ↓
Apply deletes, then upsert inserts/updates
   ↓
Advance checkpoint to end_scn only after commit
```

## Why staging tables?

Staging tables make the pipeline more robust:

- failed batches are easier to inspect
- final tables are not touched until events are staged
- CDC apply can be wrapped in one DuckDB transaction
- retries do not require guessing which rows were partially applied

## Why explicit checkpoints?

LogMiner replay must be deterministic. A table-level checkpoint table gives you:

- restart-safe CDC replay
- independent recovery per table
- visibility into failed or stale tables
- clear operational handoff for support

## Operational recommendations

Schedule the entrypoints separately:

- `run_reference.py`: weekly
- `run_daily.py`: daily
- `run_snapshot.py --group cdc_tables`: one-time initial CDC bootstrap, plus intentional re-snapshot operations
- `run_cdc.py --group cdc_tables`: every 5 minutes

Do not combine initial snapshot and 5-minute CDC in the same recurring job.
