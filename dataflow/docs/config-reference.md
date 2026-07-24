# Config Reference

Every job is one YAML file under `dataflow/configs/<env>/<team>_jobs/`,
merged with that environment's `<env>.yaml` defaults (job values win). See
`config/loader.py` for the merge and
`config/schema.py` for the full dataclass model this
document describes.

Two full worked examples exist in this repo:
`dataflow/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml` (BigQuery→GCS)
and `table3_gcs_to_bq copy.yaml` (GCS→BigQuery).

## Environment file (`<env>/<env>.yaml`)

```yaml
environment: "int"          # int | pre | prd
defaults:
  run: { region: ..., temp_location: ..., staging_location: ... }
  tracking: { project: ... }   # dataset is never defaulted -- see below
```

## Job file sections

### `job`
`name` (identity, not globally unique across config revisions -- see
data-model.md), `owner`, `description`.

### `run`
Every field maps directly onto standard Beam/Dataflow `PipelineOptions`
(see `entrypoint._build_pipeline_options`) -- unset fields let the runner's
own default apply. A field set here always wins over the equivalent
`--flag` passed via argv (e.g. `--runner=DirectRunner`), so a job's
declared config can't be silently overridden by whatever happened to be on
the launch command line.

`project` (required), `region`, `service_account`, `temp_location`,
`staging_location` -- the original core set.

Worker/execution tuning: `runner` (`"DirectRunner"` | `"DataflowRunner"` |
...), `num_workers`, `max_num_workers`, `machine_type`, `disk_size_gb`,
`use_public_ips` (bool), `subnetwork` (e.g.
`regions/REGION/subnetworks/NAME`), `dataflow_kms_key` (CMEK for Dataflow's
GBK/state operations), `labels` (a `key: value` map applied to the
Dataflow job for cost/ownership tracking).

### `tracking`
Where **this job's own** audit/control/metadata tables live -- not a
shared central dataset. `dataset` is mandatory (no framework default,
since ownership is a per-team decision); `project` falls back to
`run.project`. `metadata_table`/`audit_table`/`control_table` default to
`job_metadata`/`job_runs`/`control_rule_results`. `auto_create_tables`
(default `true`) runs `CREATE TABLE IF NOT EXISTS` in that dataset on
every launch.

### `source`
`type: "bigquery" | "gcs"` (registry: `sources/registry.py`).

- **bigquery**: `mode: "table" | "query"`. Table mode: `table_ref`,
  optional `row_restriction` (SQL predicate pushed to the Storage Read
  API) and `selected_fields`. Query mode: `sql_query`.
- **gcs**: `input_path` (glob), `format: "csv" | "parquet"`,
  `csv: {delimiter, has_header}`, `schema.explicit_schema` (required for
  CSV -- column order defines parsing order).

### `transformations`
Ordered list, each `{type, column, ...type-specific fields}` (registry:
`transforms/registry.py`).

- `rename`: `to` (new column name).
- `cast`: `to_type: string | int | float | bool | date`.
- `derive`: `expression`, evaluated via `simpleeval` (whitelist-based, no
  builtins/attribute access) with row fields as names and a small helper
  function set: `date()`, `upper()`, `lower()`, `concat()`, `abs()`,
  `round()`. E.g. `date(order_ts)`, not `order_ts.date()`.

**A transform that raises fails the whole run** -- it runs before
controls, so a bad cast is a pipeline error, not a quarantined row.

### `target`
`type: "gcs" | "bigquery"` (registry: `targets/registry.py`).

- **gcs**: `output_path`, `format: "csv" | "parquet"`, `csv.delimiter`,
  `naming.file_prefix`, `schema.explicit_schema`. `header`/`trailer` only
  apply to `format: "csv"`:
  - `header: {enabled, placement: same_file|separate_file,
    separate_file_suffix, include_column_names, custom_lines}` --
    `custom_lines` are Jinja-rendered with `job_name`, `run_id`,
    `extract_window_start`/`end`, `run_date`.
  - `trailer: {enabled, placement, separate_file_suffix, template}` --
    `template` additionally has `record_count` available (the actual
    written row count, computed after the pipeline completes for
    `same_file` placement, or via `Count.Globally()` in-pipeline for
    `separate_file`).
  - `same_file` trailer forces `num_shards=1` for the main write (see
    `targets/gcs.py` docstring for why).
- **bigquery**: `table_ref`, `write_disposition`, `create_disposition`,
  `schema`. Quarantined rows go to a sibling `<table>_quarantine` table,
  auto-created.

### `load_pattern`
`type` (registry: `load_pattern/registry.py`), with a same-named nested
key for its params:

- `full`: no params.
- `date_range`: `column`, `start_date`, `end_date` (inclusive).
- `relative_offset`: `column`, `offset_days` (1 = T-1, 2 = T-2, ...).
- `monthly`: `column`, `month: "previous" | "current" | "YYYY-MM"`.
- `incremental` (**beta**): `watermark_column`, `initial_watermark`
  (required for the first-ever run). Resumes from the last *successful*
  run's persisted watermark. Concurrent-run races and rollback-on-partial-
  failure are not yet hardened.

### `controls`
`on_failure` (fallback severity for rules that don't set their own),
`rules: [{name, column, rule_type, severity, ...type-specific fields}]`
(registry: `controls/registry.py`). `severity` is `fail | warn |
quarantine` -- router routes to the *worst* severity among failed rules;
`fail` does not abort the job mid-flight (see reconciliation.md /
airflow-orchestration.md for how that's surfaced instead).

- `type_check`: `expected_type: string | int | float | bool | date`.
  Null values pass -- pair with `not_null`.
- `not_null`: no params.
- `regex`: `pattern` (must fullmatch).

### `reconciliation`
`enabled`, `method: "row_count"` (`"checksum"` is Phase 2 and rejected by
`config/validator.py`).

### `orchestration.airflow`
Not read by the pipeline itself -- only consumed by
`tooling/generate_dag_manifest.py` to build `dag_manifest.yaml`. `dag_id`
(defaults to `job.name`), `schedule_interval` (cron or `null`),
`start_date`, `retries`, `retry_delay_minutes`, `sla_minutes`,
`depends_on` (upstream `job_name`s), `tags`, `notify.on_failure:
{channel, target}`.

## Phase 2 (not yet implemented)

JDBC sources (Oracle, SQL Server -- needs Beam's cross-language
`ReadFromJdbc`, which requires a JRE/Java expansion service regardless of
dialect), Avro/JSON targets, `range`/checksum/custom-UDF control rules,
checksum reconciliation, true mid-stream job abort on `fail`-severity
violations, incremental-load robustness.
