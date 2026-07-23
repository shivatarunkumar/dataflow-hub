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
"""DDL for the three tracking tables. One dataset per team (see
config.TrackingConfig) shares this exact schema -- see
dataflow/docs/data-model.md for the full column-by-column rationale.
"""


def job_metadata_ddl(table_id: str) -> str:
  """job_metadata: the job registry -- one row per config deploy/change.
  job_id (not job_name) is the primary key, since job_name is not unique
  across a job's config revisions.
  """
  return f"""
CREATE TABLE IF NOT EXISTS `{table_id}` (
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
CLUSTER BY job_name
"""


def job_metadata_latest_view_ddl(view_id: str, table_id: str) -> str:
  return f"""
CREATE OR REPLACE VIEW `{view_id}` AS
SELECT * EXCEPT(rn) FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY job_name ORDER BY registered_at DESC) AS rn
  FROM `{table_id}`
) WHERE rn = 1
"""


def job_runs_ddl(table_id: str) -> str:
  """job_runs: one row per run (not two) -- inserted RUNNING at launch,
  updated in place via DML when the run finishes. See
  tracking/audit_writer.py for why this requires DML, not streaming
  inserts.
  """
  return f"""
CREATE TABLE IF NOT EXISTS `{table_id}` (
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
CLUSTER BY job_name, status
"""


def job_runs_latest_view_ddl(view_id: str, table_id: str) -> str:
  return f"""
CREATE OR REPLACE VIEW `{view_id}` AS
SELECT * EXCEPT(rn) FROM (
  SELECT *, ROW_NUMBER() OVER (
    PARTITION BY job_name ORDER BY start_ts DESC) AS rn
  FROM `{table_id}`
) WHERE rn = 1
"""


def control_rule_results_ddl(table_id: str) -> str:
  """control_rule_results: one row per rule per run, written once at run
  completion.
  """
  return f"""
CREATE TABLE IF NOT EXISTS `{table_id}` (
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
CLUSTER BY job_name, rule_name
"""
