# Reconciliation & File Validation

Run by the **launcher process after the Beam pipeline completes**
(`entrypoint._run_and_reconcile`), not inside workers -- both the count
and file-validation detail need the finished output, not a mid-pipeline
snapshot.

## Row-count reconciliation

- **Source side**: `SourceConnector.count_rows()` (registry:
  `sources/registry.py`) -- an independent re-query, not the pipeline's
  own read-stage metric. `sources/bigquery.py` issues a fresh
  `SELECT COUNT(*)` with the same `row_restriction`/window filter;
  `sources/gcs.py` re-reads the matched files. Deliberately separate from
  `rows_read` so a bug in the read stage itself can't mask itself.
- **Target side**: `TargetValidator.count_rows()` (registry:
  `reconciliation/registry.py`) -- same principle, applied post-write.
  `reconciliation/gcs_file_validator.py` re-reads the written files
  (excluding the quarantine subdirectory and any separate header/trailer
  files); `reconciliation/bigquery_target_validator.py` runs
  `SELECT COUNT(*)` against the target table (v1: whole-table count, not
  scoped to this run alone -- see its module docstring for the
  WRITE_APPEND caveat).
- Results land directly in `job_runs.source_row_count`,
  `target_row_count`, `reconciliation_delta`, `reconciliation_status` --
  first-class columns, queryable without JSON parsing.
- Combined with `rows_read`/`rows_written` (the pipeline's own metrics),
  this gives a genuine three-way check: if the pipeline metric matches the
  independent target count but not the independent source count, the bug
  is upstream of the write stage.

## GCS file validation

`reconciliation/gcs_file_validator.py.validate()` returns a dict stored
in `job_runs.reconciliation_details`:

- `existence_check`: fails if zero data files were found but rows were
  expected.
- `unexpected_files`: files under `output_path` that don't match this
  job's `naming.file_prefix` convention (excluding the quarantine
  subdirectory) -- catches a stale file from a differently-configured run.
- `empty_files`: any matched data file with zero rows.
- `trailer_self_consistency` (if `trailer.enabled`): re-renders the
  trailer template using the *actual* independently-computed row count
  and compares it byte-for-byte against what's really in the file --
  catches a trailer computed from a stale/incorrect count.

## Sequencing (why order matters here)

1. `source.count_rows()` -- independent source count.
2. Pipeline runs to completion.
3. `target_validator.count_rows()` -- independent target count. Run
   **before** any `same_file` trailer is appended, so the trailer line
   itself is never miscounted as a data row.
4. If the target write produced a `PendingTrailer` (a `same_file` trailer
   needs the final count, which isn't known until step 3),
   `targets/gcs.finalize_trailer()` appends it now, using the count from
   step 3.
5. `target_validator.validate()` -- file-level checks, including trailer
   self-consistency, which needs the trailer to actually exist by now.

A `separate_file` trailer doesn't need this dance -- it's computed via
`beam.combiners.Count.Globally()` and written as part of the pipeline
itself, so it already exists by the time step 3 runs (and is excluded
from that count by filename pattern).

## v1 gaps (documented, not silently absent)

- Checksum-based reconciliation is not implemented; `config/validator.py`
  rejects `reconciliation.method: "checksum"` outright rather than
  silently no-op'ing.
- BigQuery target reconciliation counts the whole table, not just this
  run's rows, unless the job is the sole writer or uses
  `WRITE_TRUNCATE`.
