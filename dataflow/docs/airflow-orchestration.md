# Airflow Orchestration

Cloud Composer schedules and triggers every job, built from the same job
configs -- not a parallel scheduling mechanism.

## Why a manifest, not the job configs directly

Airflow's scheduler re-parses every DAG file on a short interval
(~30s by default). Reading dozens of full job-config YAMLs (which can
include large `controls`/`transformations` blocks) on every cycle is a
standard Airflow anti-pattern. So generation is two steps:

1. **`dataflow_framework/tooling/generate_dag_manifest.py`** (CI time, not
   DAG-parse time) scans every `configs/<env>/<team>_jobs/*.yaml`,
   extracts only the `orchestration.airflow` block + job identity +
   tracking location, and writes one small `configs/<env>/dag_manifest.yaml`.
   Run it locally:
   ```bash
   python -m dataflow_framework.tooling.generate_dag_manifest --env_dir=dataflow/configs/int
   ```
   Configs with no `orchestration.airflow` block, or that fail to parse
   (e.g. still-empty placeholder files), are skipped with a warning --
   not a hard failure -- so one broken/incomplete job config doesn't take
   down manifest generation for everyone else. Run this as a CI step
   whenever configs change.
2. **`airflow_dags/dataflow_job_dag_factory.py`** (Airflow-parse time,
   fast) -- a single file deployed to Composer's DAGs bucket -- reads only
   that manifest and builds one `DAG` per entry.

## Per-job DAG: two tasks, not one

```
launch_<dag_id>  ->  check_run_status_<dag_id>
```

- **`launch_<dag_id>`**: `DataflowStartFlexTemplateOperator` launches the
  shared Flex Template with `--parameters config=<config_path>`. The
  entire pipeline -- read, transform, controls, write, reconciliation,
  tracking writes -- happens inside this one Dataflow job.
- **`check_run_status_<dag_id>`**: pulls the Dataflow job id this task
  just launched from XCom, then queries **this job's own** `job_runs`
  table (dataset resolved from the manifest, since tracking is per-team)
  by `dataflow_job_id` -- not by our internal `run_id`, which Airflow
  never sees, and not via `job_runs_latest`, which answers "the latest
  run for this job_name" and could race with a concurrent run of the same
  job. Fails the Airflow task if `status != SUCCEEDED` or
  `reconciliation_status == 'MISMATCH'`.

  This is what closes the gap from controls/router.py's v1 semantics: a
  `fail`-severity control violation doesn't abort the Dataflow job
  mid-flight, so the launch task can report success at the infra level
  while `check_run_status` still turns the Airflow DAG run red for a
  data-quality failure -- which is what actually pages someone.

## Cross-job dependencies

`depends_on: [job_name, ...]` in a job's `orchestration.airflow` block
becomes an `ExternalTaskSensor` waiting on the upstream job's DAG
(`mode="reschedule"`, `allowed_states=["success"]`) before `launch` runs.

## Configuration (Airflow Variables)

- `dataflow_framework_configs_root` -- e.g. `gs://your-org-dataflow-configs`
- `dataflow_framework_environment` -- `int | pre | prd`
- `dataflow_framework_flex_template_path` -- the shared template's GCS path

## Deploying

`dataflow/airflow_dags/dataflow_job_dag_factory.py` and
`dataflow/configs/<env>/dag_manifest.yaml` both need to be synced to
Composer's `gs://<composer-bucket>/dags/` (the factory) and wherever
`dataflow_framework_configs_root` points (the manifest + job configs) --
by whatever CI/CD pipeline also publishes the Poetry package and builds
the Flex Template image (deployment-guide.md).
