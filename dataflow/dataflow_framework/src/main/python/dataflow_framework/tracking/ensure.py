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
"""Idempotently provisions a team's tracking tables (job_metadata, job_runs,
control_rule_results + their _latest views) in whatever dataset their
config points at. Runs once per job launch, guarded by
tracking.auto_create_tables.
"""

from google.cloud import bigquery

from dataflow_framework.config import schema
from dataflow_framework.tracking import schema as tracking_schema


def table_ids(config: schema.Config) -> dict[str, str]:
  """Fully qualified `project.dataset.table` ids for this job's tracking
  tables, resolving tracking.project against run.project when unset.
  """
  project = config.tracking.project or config.run.project
  dataset = f"{project}.{config.tracking.dataset}"
  return {
      "dataset": dataset,
      "job_metadata": f"{dataset}.{config.tracking.metadata_table}",
      "job_metadata_latest": f"{dataset}.{config.tracking.metadata_table}_latest",
      "job_runs": f"{dataset}.{config.tracking.audit_table}",
      "job_runs_latest": f"{dataset}.{config.tracking.audit_table}_latest",
      "control_rule_results": f"{dataset}.{config.tracking.control_table}",
  }


def ensure_tracking_tables(config: schema.Config) -> dict[str, str]:
  """Creates this job's tracking tables/views if they don't already exist.

  Args:
    config: the fully merged job Config.

  Returns:
    The fully qualified table/view ids (see table_ids()), so callers don't
    have to recompute them.
  """
  ids = table_ids(config)
  if not config.tracking.auto_create_tables:
    return ids

  project = config.tracking.project or config.run.project
  client = bigquery.Client(project=project)
  client.create_dataset(ids["dataset"], exists_ok=True)

  for ddl in (
      tracking_schema.job_metadata_ddl(ids["job_metadata"]),
      tracking_schema.job_metadata_latest_view_ddl(ids["job_metadata_latest"],
                                                    ids["job_metadata"]),
      tracking_schema.job_runs_ddl(ids["job_runs"]),
      tracking_schema.job_runs_latest_view_ddl(ids["job_runs_latest"],
                                                ids["job_runs"]),
      tracking_schema.control_rule_results_ddl(ids["control_rule_results"]),
  ):
    client.query(ddl).result()

  return ids
