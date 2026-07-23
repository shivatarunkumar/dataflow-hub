# Data Model

Three BigQuery tables, schema defined once in
`dataflow_framework/tracking/schema.py`, **instantiated per team** in
whatever dataset their own job config points at (`tracking.dataset`) --
never a shared central dataset. `tracking/ensure.py` runs
`CREATE TABLE IF NOT EXISTS` for all three on every job launch (guarded by
`tracking.auto_create_tables`).

## 1. `job_metadata` -- job registry

One row per config deploy/change (append-only). **`job_id`, not
`job_name`, is the primary key** -- `job_name` identifies "the job" across
all its config revisions and is *not unique* in this table. Written by
`tracking/metadata_writer.py` only when a job's `config_hash` changes
(via a plain streaming insert -- this table is never updated).

Key columns: `job_id`, `job_name`, `job_owner`, `environment`,
`config_path`, `config_hash`, `framework_version`, `source_type` /
`source_descriptor` (JSON, the *declared* source config), `target_type` /
`target_descriptor`, `transformations_summary` / `controls_summary`
(JSON, the *declared* definitions -- distinct from `job_runs`'s "what a
specific run actually used" and `control_rule_results`'s "what actually
happened"), `load_pattern_type`, `tracking_project` / `tracking_dataset`
(self-referential -- lets a cross-team catalog query "who's tracking
where"), `dag_id`, `schedule_interval`, `retries`,
`retry_delay_minutes`, `sla_minutes`, `depends_on` (JSON array),
`tags` (JSON array), `notify_channel` / `notify_target`, `active`,
`registered_at`.

View `job_metadata_latest`: latest row per `job_name`.

### DDL

Rendered from `tracking/schema.py` (the source of truth --
`tracking/ensure.py` runs these, with `{table_id}`/`{view_id}` substituted
for this job's actual `tracking.project`/`tracking.dataset`, as
`CREATE TABLE IF NOT EXISTS` on every job launch). Shown here against the
`table1_bq_to_gcs.yaml` example job's tracking location.

```sql
CREATE TABLE IF NOT EXISTS `myorg-dataflow-int.risk_team_audit.job_metadata` (
  job_id STRING NOT NULL,
  job_name STRING NOT NULL,
  job_owner STRING,
  description STRING,
  environment STRING NOT NULL,
  config_path STRING NOT NULL,
  config_hash STRING NOT NULL,
  framework_version STRING NOT NULL,
  source_type STRING NOT NULL,
  source_descriptor STRING,
  target_type STRING NOT NULL,
  target_descriptor STRING,
  transformations_summary STRING,
  controls_summary STRING,
  load_pattern_type STRING NOT NULL,
  tracking_project STRING,
  tracking_dataset STRING,
  dag_id STRING,
  schedule_interval STRING,
  retries INT64,
  retry_delay_minutes INT64,
  sla_minutes INT64,
  depends_on STRING,
  tags STRING,
  notify_channel STRING,
  notify_target STRING,
  active BOOL NOT NULL,
  registered_at TIMESTAMP NOT NULL
)
CLUSTER BY job_name;

CREATE OR REPLACE VIEW `myorg-dataflow-int.risk_team_audit.job_metadata_latest` AS
SELECT * EXCEPT(rn) FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY job_name ORDER BY registered_at DESC) AS rn
  FROM `myorg-dataflow-int.risk_team_audit.job_metadata`
) WHERE rn = 1;
```

## 2. `job_runs` -- audit / run history

**One row per run**, not two. `run_id` is the primary key: `INSERT`ed
with `status='RUNNING'` at launch, `UPDATE`d in place at completion. This
requires actual DML (`tracking/audit_writer.py`), not the streaming-insert
API -- BigQuery's streaming buffer blocks `UPDATE` on a just-streamed row
for up to ~90 minutes. Because BigQuery serializes concurrent mutating DML
against one table, `audit_writer.py` retries with backoff on contention
rather than failing a run just because another run's completion `UPDATE`
was in flight.

Key columns: `run_id` (PK), `job_name`, **`job_id` (FK →
`job_metadata.job_id` -- join on this, never on `job_name` alone, which is
ambiguous once a job has been redefined)**, `dataflow_job_id` (GCP's own
Dataflow job id -- unrelated to `job_id` despite the similar name),
`gcp_project`, `region`, `source_type` / `source_descriptor`,
`target_type` / `target_descriptor`, `load_pattern_type`,
`extract_window_start` / `extract_window_end` (every load pattern
normalizes to this), `watermark_column` / `watermark_value_used` /
`watermark_value_new` (for `incremental`), `start_ts` / `end_ts`,
**`status`** (`RUNNING | SUCCEEDED | FAILED | SUCCEEDED_WITH_WARNINGS` --
this is the column that answers "did the job succeed"), `rows_read` /
`rows_written` (the *pipeline's own* metrics, from
`orchestrator._CountingDoFn`), `rows_quarantined` (control-rule failure
count), **`source_row_count` / `target_row_count`** (independent
re-counts, not pipeline metrics -- see reconciliation.md),
**`reconciliation_delta`** (`source_row_count - target_row_count`; this
is the reconciliation failure count -- 0 is a match), `reconciliation_status`
/ `reconciliation_method` / `reconciliation_details` (JSON, target-type-
specific detail), `error_details`, `created_at`, `updated_at`.

View `job_runs_latest`: latest run per `job_name` (any status) --
`incremental`'s watermark lookup additionally filters
`status = 'SUCCEEDED'` on the base table (not this view), since the truly
latest run might have failed.

### DDL

```sql
CREATE TABLE IF NOT EXISTS `myorg-dataflow-int.risk_team_audit.job_runs` (
  run_id STRING NOT NULL,
  job_name STRING NOT NULL,
  job_id STRING NOT NULL,
  dataflow_job_id STRING,
  gcp_project STRING NOT NULL,
  region STRING,
  source_type STRING NOT NULL,
  source_descriptor STRING,
  target_type STRING NOT NULL,
  target_descriptor STRING,
  load_pattern_type STRING NOT NULL,
  extract_window_start TIMESTAMP,
  extract_window_end TIMESTAMP,
  watermark_column STRING,
  watermark_value_used TIMESTAMP,
  watermark_value_new TIMESTAMP,
  start_ts TIMESTAMP NOT NULL,
  end_ts TIMESTAMP,
  status STRING NOT NULL,
  rows_read INT64,
  rows_written INT64,
  rows_quarantined INT64,
  source_row_count INT64,
  target_row_count INT64,
  reconciliation_delta INT64,
  reconciliation_status STRING,
  reconciliation_method STRING,
  reconciliation_details STRING,
  error_details STRING,
  created_at TIMESTAMP NOT NULL,
  updated_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(start_ts)
CLUSTER BY job_name, status;

CREATE OR REPLACE VIEW `myorg-dataflow-int.risk_team_audit.job_runs_latest` AS
SELECT * EXCEPT(rn) FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY job_name ORDER BY start_ts DESC) AS rn
  FROM `myorg-dataflow-int.risk_team_audit.job_runs`
) WHERE rn = 1;
```

## 3. `control_rule_results` -- control table

One row per rule per run, written once at completion from
`controls/router.py`'s Beam counters (`tracking/control_writer.py`).

Columns: `run_id` (FK → `job_runs.run_id`), `job_name` (denormalized),
`rule_name`, `column_name`, `rule_type`, `severity`, `records_evaluated` /
`records_passed` / `records_failed`, `sample_failure_messages` (JSON
array -- **always empty in v1**, see README's known limitations),
`evaluated_at`.

### DDL

```sql
CREATE TABLE IF NOT EXISTS `myorg-dataflow-int.risk_team_audit.control_rule_results` (
  run_id STRING NOT NULL,
  job_name STRING NOT NULL,
  rule_name STRING NOT NULL,
  column_name STRING,
  rule_type STRING NOT NULL,
  severity STRING NOT NULL,
  records_evaluated INT64,
  records_passed INT64,
  records_failed INT64,
  sample_failure_messages STRING,
  evaluated_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(evaluated_at)
CLUSTER BY job_name, rule_name;
```

## Useful joins

- Exact config a specific historical run used:
  `job_runs.job_id ⋈ job_metadata.job_id` (not `job_name`).
- Which rule caused today's quarantines: `control_rule_results ⋈
  job_runs ON run_id`.
- Last successful run + watermark for a job: `job_runs WHERE job_name=...
  AND status='SUCCEEDED' ORDER BY start_ts DESC LIMIT 1`.
