# Deployment Guide

## Local / dev (no image build)

```bash
cd dataflow/dataflow_framework
python3 -m venv .venv && source .venv/bin/activate
pip install -e .
python -m dataflow_framework.entrypoint \
    --config=dataflow/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml \
    --runner=DirectRunner
```

Requires GCP Application Default Credentials
(`gcloud auth application-default login`) for any job whose source/target
is BigQuery, or whose `tracking.auto_create_tables` provisions real
tables. The GCS↔GCS code paths need no GCP credentials at all -- see
`src/test/python/integration/test_gcs_to_gcs_end_to_end.py` for a fully
local example.

## Publishing the library

```bash
cd dataflow/dataflow_framework
poetry build          # produces dist/dataflow_framework-<version>.tar.gz
gsutil cp dist/dataflow_framework-<version>.tar.gz \
    gs://<YOUR_ARTIFACT_BUCKET>/extra-python-packages/
```

Then update `team_wrapper/requirements.txt`'s
`https://storage.googleapis.com/<YOUR_ARTIFACT_BUCKET>/...` line to the
new version. (`<YOUR_ARTIFACT_BUCKET>` is a placeholder -- this repo has
no artifact bucket of its own; point it at your org's.)

## Building the shared Flex Template

One image serves every team -- it's parameterized entirely by `--config`,
so most teams never need their own image.

```bash
cd dataflow/dataflow_framework/team_wrapper
docker build -t gcr.io/<PROJECT>/dataflow-framework-team-wrapper:<version> .
docker push gcr.io/<PROJECT>/dataflow-framework-team-wrapper:<version>

gcloud dataflow flex-template build \
    gs://<YOUR_ARTIFACT_BUCKET>/templates/dataflow-framework-team-wrapper.json \
    --image gcr.io/<PROJECT>/dataflow-framework-team-wrapper:<version> \
    --sdk-language PYTHON
```

## Running a job on Dataflow

```bash
gcloud dataflow flex-template run risk-table1-$(date +%Y%m%d) \
    --template-file-gcs-location=gs://<YOUR_ARTIFACT_BUCKET>/templates/dataflow-framework-team-wrapper.json \
    --parameters config=gs://<CONFIGS_BUCKET>/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml \
    --region=us-central1
```

In production, jobs are launched by Airflow
(`DataflowStartFlexTemplateOperator`), not run by hand -- see
airflow-orchestration.md.

## Custom footprint escape hatch

A team needing an extra connector/dependency not in the shared image can
fork `team_wrapper/` into their own Flex Template rather than the shared
one -- `main.py` is ~10 lines that just calls
`dataflow_framework.entrypoint.main()`, so forking costs almost nothing.
