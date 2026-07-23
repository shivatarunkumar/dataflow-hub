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
"""Writes job_metadata. Append-only and never updated, so a plain streaming
insert (not DML) is fine here -- unlike job_runs, see audit_writer.py.
"""

import datetime
import json
import uuid

from google.cloud import bigquery

from dataflow_framework import __version__
from dataflow_framework.config import schema
from dataflow_framework.tracking import descriptors


def register_if_changed(
    config: schema.Config,
    ids: dict[str, str],
) -> str:
  """Registers a new job_metadata row if this config_hash hasn't been seen
  for this job_name before; otherwise reuses the existing job_id.

  Args:
    config: the fully merged job Config.
    ids: table ids from tracking.ensure.ensure_tracking_tables().

  Returns:
    The job_id to stamp onto this run's job_runs row.
  """
  project = config.tracking.project or config.run.project
  client = bigquery.Client(project=project)

  existing = _latest_for_job(client, ids["job_metadata_latest"],
                              config.job.name)
  if existing is not None and existing["config_hash"] == config.config_hash:
    return existing["job_id"]

  job_id = str(uuid.uuid4())
  row = _build_row(config, ids, job_id)
  errors = client.insert_rows_json(ids["job_metadata"], [row])
  if errors:
    raise RuntimeError(f"Failed to write job_metadata row: {errors}")
  return job_id


def _latest_for_job(client: bigquery.Client, view_id: str,
                     job_name: str) -> dict | None:
  query = f"SELECT job_id, config_hash FROM `{view_id}` WHERE job_name = @job_name"
  job_config = bigquery.QueryJobConfig(query_parameters=[
      bigquery.ScalarQueryParameter("job_name", "STRING", job_name)
  ])
  rows = list(client.query(query, job_config=job_config).result())
  return dict(rows[0]) if rows else None


def _build_row(config: schema.Config, ids: dict[str, str],
                job_id: str) -> dict:
  airflow = config.orchestration.airflow
  notify = airflow.notify_on_failure if airflow else None
  return {
      "job_id": job_id,
      "job_name": config.job.name,
      "job_owner": config.job.owner,
      "description": config.job.description,
      "environment": config.environment,
      "config_path": config.config_path,
      "config_hash": config.config_hash,
      "framework_version": __version__,
      "source_type": config.source.type,
      "source_descriptor": json.dumps(
          descriptors.source_descriptor(config.source)),
      "target_type": config.target.type,
      "target_descriptor": json.dumps(
          descriptors.target_descriptor(config.target)),
      "transformations_summary": json.dumps([
          {"type": t.type, "column": t.column} for t in config.transformations
      ]),
      "controls_summary": json.dumps([{
          "name": r.name,
          "rule_type": r.rule_type,
          "severity": r.severity,
      } for r in config.controls.rules]),
      "load_pattern_type": config.load_pattern.type,
      "tracking_project": config.tracking.project or config.run.project,
      "tracking_dataset": config.tracking.dataset,
      "dag_id": airflow.dag_id if airflow else None,
      "schedule_interval": airflow.schedule_interval if airflow else None,
      "retries": airflow.retries if airflow else None,
      "retry_delay_minutes": airflow.retry_delay_minutes if airflow else None,
      "sla_minutes": airflow.sla_minutes if airflow else None,
      "depends_on": json.dumps(airflow.depends_on if airflow else []),
      "tags": json.dumps(airflow.tags if airflow else []),
      "notify_channel": notify.channel if notify else None,
      "notify_target": notify.target if notify else None,
      "active": True,
      "registered_at": datetime.datetime.now(
          datetime.timezone.utc).isoformat(),
  }
