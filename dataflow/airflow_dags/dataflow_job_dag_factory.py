# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.
"""Dynamically generates one Airflow DAG per job entry in this
environment's dag_manifest.yaml (see
dataflow_framework/src/main/tooling/generate_dag_manifest.py). Deployed as a single
file to Composer's DAGs bucket -- see dataflow/docs/airflow-orchestration.md
for the full design rationale (why a manifest instead of parsing every job
config at DAG-parse time).

Each job gets two tasks:
  launch_<dag_id>       -- DataflowStartFlexTemplateOperator, runs the
                            shared Flex Template with --config pointing at
                            this job's file.
  check_run_status_<..> -- looks up this run's job_runs row (in the job's
                            OWN tracking dataset -- not centralized) by
                            dataflow_job_id, and fails the Airflow task if
                            status != SUCCEEDED or reconciliation
                            mismatched. This is what actually pages
                            someone for a data-quality failure the
                            Dataflow job itself doesn't hard-fail on (see
                            controls/router.py's fail-severity semantics).

Configure via Airflow Variables:
  dataflow_framework_configs_root      e.g. gs://your-org-dataflow-configs
  dataflow_framework_environment       e.g. int | pre | prd
  dataflow_framework_flex_template_path
                                        gs://.../templates/team-wrapper.json
"""

import datetime

import yaml
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.dataflow import (
    DataflowStartFlexTemplateOperator,)
from airflow.sensors.external_task import ExternalTaskSensor

CONFIGS_ROOT = Variable.get(
    "dataflow_framework_configs_root",
    default_var="gs://your-org-dataflow-configs")
ENVIRONMENT = Variable.get("dataflow_framework_environment", default_var="int")
FLEX_TEMPLATE_GCS_PATH = Variable.get(
    "dataflow_framework_flex_template_path",
    default_var="gs://your-org-dataflow-artifacts/templates/"
    "dataflow-framework-team-wrapper.json")

LAUNCH_TASK_PREFIX = "launch_"
CHECK_TASK_PREFIX = "check_run_status_"


def _load_manifest() -> dict:
  from google.cloud import storage  # pylint: disable=import-outside-toplevel

  manifest_path = f"{CONFIGS_ROOT}/{ENVIRONMENT}/dag_manifest.yaml"
  bucket_name, blob_path = manifest_path.replace("gs://", "").split("/", 1)
  content = storage.Client().bucket(bucket_name).blob(
      blob_path).download_as_text()
  return yaml.safe_load(content)


def _check_run_status(job_entry: dict, **context) -> None:
  from google.cloud import bigquery  # pylint: disable=import-outside-toplevel

  ti = context["ti"]
  launch_result = ti.xcom_pull(task_ids=f"{LAUNCH_TASK_PREFIX}{job_entry['dag_id']}")
  dataflow_job_id = (launch_result or {}).get("job", {}).get("id")
  if not dataflow_job_id:
    raise ValueError(
        f"No Dataflow job id returned by the launch task for "
        f"{job_entry['job_name']!r} -- cannot check run status")

  client = bigquery.Client(project=job_entry["tracking_project"])
  table_id = (
      f"{job_entry['tracking_project']}.{job_entry['tracking_dataset']}."
      f"{job_entry['audit_table']}")
  query = (
      f"SELECT status, reconciliation_status FROM `{table_id}` "
      f"WHERE dataflow_job_id = @dataflow_job_id "
      f"ORDER BY start_ts DESC LIMIT 1")
  job_config = bigquery.QueryJobConfig(query_parameters=[
      bigquery.ScalarQueryParameter("dataflow_job_id", "STRING",
                                     dataflow_job_id)
  ])
  rows = list(client.query(query, job_config=job_config).result())
  if not rows:
    raise ValueError(
        f"No job_runs row found for dataflow_job_id={dataflow_job_id!r} "
        f"(job {job_entry['job_name']!r})")

  status = rows[0]["status"]
  reconciliation_status = rows[0]["reconciliation_status"]
  if status != "SUCCEEDED":
    raise ValueError(
        f"{job_entry['job_name']!r} run status={status!r} (dataflow_job_id="
        f"{dataflow_job_id!r})")
  if reconciliation_status == "MISMATCH":
    raise ValueError(
        f"{job_entry['job_name']!r} reconciliation_status=MISMATCH "
        f"(dataflow_job_id={dataflow_job_id!r})")


def _build_dag(job_entry: dict) -> DAG:
  default_args = {
      "retries": job_entry.get("retries", 0),
      "retry_delay": datetime.timedelta(
          minutes=job_entry.get("retry_delay_minutes", 5)),
  }
  if job_entry.get("sla_minutes"):
    default_args["sla"] = datetime.timedelta(minutes=job_entry["sla_minutes"])

  start_date = (
      datetime.datetime.fromisoformat(job_entry["start_date"])
      if job_entry.get("start_date") else datetime.datetime(2026, 1, 1))

  dag = DAG(
      dag_id=job_entry["dag_id"],
      description=f"dataflow_framework job: {job_entry['job_name']}",
      schedule_interval=job_entry.get("schedule_interval"),
      start_date=start_date,
      catchup=False,
      default_args=default_args,
      tags=job_entry.get("tags", []) + ["dataflow_framework"],
  )

  with dag:
    launch = DataflowStartFlexTemplateOperator(
        task_id=f"{LAUNCH_TASK_PREFIX}{job_entry['dag_id']}",
        project_id=job_entry["tracking_project"],
        body={
            "launchParameter": {
                "jobName": job_entry["dag_id"].replace("_", "-"),
                "containerSpecGcsPath": FLEX_TEMPLATE_GCS_PATH,
                "parameters": {
                    "config": job_entry["config_path"],
                },
            }
        },
    )
    check_status = PythonOperator(
        task_id=f"{CHECK_TASK_PREFIX}{job_entry['dag_id']}",
        python_callable=_check_run_status,
        op_kwargs={"job_entry": job_entry},
    )
    launch >> check_status

    for upstream_job_name in job_entry.get("depends_on", []):
      ExternalTaskSensor(
          task_id=f"wait_for_{upstream_job_name}",
          external_dag_id=upstream_job_name,
          allowed_states=["success"],
          mode="reschedule",
      ) >> launch

  return dag


for _job_entry in _load_manifest().get("jobs", []):
  globals()[_job_entry["dag_id"]] = _build_dag(_job_entry)
