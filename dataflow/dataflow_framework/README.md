# dataflow_framework

A centralized, config-driven Apache Beam framework: teams deploy Dataflow
jobs by writing a YAML config, not pipeline code. Describe a source, a
target, transformations, a load pattern, and data-quality "controls", and
get audit/reconciliation tracking for free.

See `dataflow/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml` and
`table3_gcs_to_bq copy.yaml` for two real, working examples (BigQuery→GCS
and GCS→BigQuery). Full reference docs live in `dataflow/docs/`.

## Quickstart (local, no GCP needed for the GCS↔GCS path)

```bash
cd dataflow/dataflow_framework
python3 -m venv .venv && source .venv/bin/activate
pip install -e .
python -m pytest src/test/python/unit src/test/python/integration
```

The integration test runs a full read → transform → controls → write →
reconcile pipeline via `DirectRunner` against local files (no GCP
credentials required) -- read it for a worked example of the public API.

## Running a real job locally

```bash
source .venv/bin/activate
python -m dataflow_framework.entrypoint \
    --config=configs/int/risk_team_jobs/table1_bq_to_gcs.yaml \
    --runner=DirectRunner
```

This requires real GCP credentials (Application Default Credentials --
`gcloud auth application-default login`) since that config's source/target
are BigQuery/GCS, and it will provision (`CREATE TABLE IF NOT EXISTS`) this
job's tracking tables in whatever dataset `tracking.dataset` points at.

## Library API

```python
from dataflow_framework.entrypoint import run_pipeline

result = run_pipeline(
    "dataflow/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml",
    argv=["--runner=DirectRunner"],
)
print(result.status, result.reconciliation_status, result.reconciliation_delta)
```

This is what every per-team Flex Template wrapper
(`dataflow/dataflow_framework/team_wrapper/main.py`) calls -- see
`dataflow/docs/deployment-guide.md` for how a config-driven job actually
gets built into a container and deployed.

## Package layout

```
dataflow_framework/
├── config/          # schema (dataclasses), loader (env+job merge), validator
├── sources/         # SourceConnector registry: bigquery, gcs
├── transforms/      # ColumnTransform registry: rename, cast, derive
├── controls/        # Rule registry (type_check, not_null, regex) + router.py
├── targets/         # TargetWriter registry: gcs (header/trailer), bigquery
├── load_pattern/    # LoadPatternResolver registry: full, date_range,
│                    #   relative_offset, monthly, incremental
├── tracking/        # job_metadata/job_runs/control_rule_results schema +
│                    #   writers (see dataflow/docs/data-model.md)
├── reconciliation/  # TargetValidator registry: independent row counts +
│                    #   GCS file validation (see dataflow/docs/reconciliation.md)
├── tooling/         # generate_dag_manifest.py
├── orchestrator.py  # wires the above into one Beam pipeline
└── entrypoint.py    # run_pipeline() / build_pipeline() -- the public API
```

Every extension point (source, target, transform, control rule, load
pattern) is a registry: adding a new one is a new file with a
`@register_*` decorator, imported once in that module's `registry.py` --
nothing else in the framework changes. See `dataflow/docs/config-reference.md`
for the full config schema.

## Known v1 limitations (documented, not hidden)

- A transform that raises (e.g. `cast` on unparseable data) fails the whole
  pipeline -- it is not routed through the controls/quarantine system,
  which only evaluates already-transformed rows. Bad-format data should be
  caught by upstream data quality, or by choosing `derive`/`cast`
  expressions that tolerate it.
- `reconciliation.method: "checksum"` and JDBC sources (Oracle, SQL
  Server) are Phase 2 -- see `dataflow/docs/config-reference.md`.
- `control_rule_results.sample_failure_messages` is always empty in v1
  (counts only, no sample capture yet).
