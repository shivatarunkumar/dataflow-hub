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
"""Writes job_runs: one row per run, INSERTed RUNNING at launch and UPDATEd
in place at completion -- via BigQuery DML (not the streaming-insert API),
since streaming-inserted rows can't be reliably UPDATEd for up to ~90
minutes (BigQuery's streaming buffer restriction). BigQuery serializes
concurrent mutating DML statements against the same table, so this module
retries with backoff on contention rather than failing a run just because
another run's completion UPDATE was in flight at the same moment.
"""

import datetime
import json
import time
from typing import Optional

from google.api_core import exceptions as gcp_exceptions
from google.cloud import bigquery

from dataflow_framework.config import schema
from dataflow_framework.run_context import RunContext
from dataflow_framework.tracking import descriptors

_MAX_RETRIES = 5
_INITIAL_BACKOFF_SECONDS = 2

_COLUMN_TYPES = {
    "run_id": "STRING",
    "job_name": "STRING",
    "job_id": "STRING",
    "dataflow_job_id": "STRING",
    "gcp_project": "STRING",
    "region": "STRING",
    "source_type": "STRING",
    "source_descriptor": "STRING",
    "target_type": "STRING",
    "target_descriptor": "STRING",
    "load_pattern_type": "STRING",
    "extract_window_start": "TIMESTAMP",
    "extract_window_end": "TIMESTAMP",
    "watermark_column": "STRING",
    "watermark_value_used": "TIMESTAMP",
    "watermark_value_new": "TIMESTAMP",
    "start_ts": "TIMESTAMP",
    "end_ts": "TIMESTAMP",
    "status": "STRING",
    "rows_read": "INT64",
    "rows_written": "INT64",
    "rows_quarantined": "INT64",
    "source_row_count": "INT64",
    "target_row_count": "INT64",
    "reconciliation_delta": "INT64",
    "reconciliation_status": "STRING",
    "reconciliation_method": "STRING",
    "reconciliation_details": "STRING",
    "error_details": "STRING",
    "created_at": "TIMESTAMP",
    "updated_at": "TIMESTAMP",
}


def start_run(
    config: schema.Config,
    ids: dict[str, str],
    run_context: RunContext,
    job_id: str,
) -> None:
  """INSERTs this run's job_runs row with status='RUNNING'."""
  window = run_context.effective_window
  values = {
      "run_id": run_context.run_id,
      "job_name": config.job.name,
      "job_id": job_id,
      "dataflow_job_id": None,
      "gcp_project": config.run.project,
      "region": config.run.region,
      "source_type": config.source.type,
      "source_descriptor": json.dumps(
          descriptors.source_descriptor(config.source)),
      "target_type": config.target.type,
      "target_descriptor": json.dumps(
          descriptors.target_descriptor(config.target)),
      "load_pattern_type": config.load_pattern.type,
      "extract_window_start": window.start,
      "extract_window_end": window.end,
      "watermark_column": window.watermark_column,
      "watermark_value_used": window.watermark_value_used,
      "watermark_value_new": None,
      "start_ts": run_context.start_ts,
      "end_ts": None,
      "status": "RUNNING",
      "rows_read": None,
      "rows_written": None,
      "rows_quarantined": None,
      "source_row_count": None,
      "target_row_count": None,
      "reconciliation_delta": None,
      "reconciliation_status": None,
      "reconciliation_method": None,
      "reconciliation_details": None,
      "error_details": None,
      "created_at": run_context.start_ts,
      "updated_at": run_context.start_ts,
  }
  columns = ", ".join(values)
  placeholders = ", ".join(f"@{k}" for k in values)
  dml = f"INSERT INTO `{ids['job_runs']}` ({columns}) VALUES ({placeholders})"
  _execute_with_retry(_client(config), dml, values)


def complete_run(
    config: schema.Config,
    ids: dict[str, str],
    run_id: str,
    *,
    status: str,
    rows_read: Optional[int],
    rows_written: Optional[int],
    rows_quarantined: Optional[int],
    source_row_count: Optional[int],
    target_row_count: Optional[int],
    reconciliation_delta: Optional[int],
    reconciliation_status: Optional[str],
    reconciliation_method: Optional[str],
    reconciliation_details: Optional[dict],
    error_details: Optional[str],
    dataflow_job_id: Optional[str],
    watermark_value_new: Optional[datetime.datetime],
) -> None:
  """UPDATEs this run's job_runs row with its final status/metrics."""
  now = datetime.datetime.now(datetime.timezone.utc)
  values = {
      "run_id": run_id,
      "end_ts": now,
      "status": status,
      "rows_read": rows_read,
      "rows_written": rows_written,
      "rows_quarantined": rows_quarantined,
      "source_row_count": source_row_count,
      "target_row_count": target_row_count,
      "reconciliation_delta": reconciliation_delta,
      "reconciliation_status": reconciliation_status,
      "reconciliation_method": reconciliation_method,
      "reconciliation_details": (
          json.dumps(reconciliation_details)
          if reconciliation_details is not None else None),
      "error_details": error_details,
      "dataflow_job_id": dataflow_job_id,
      "watermark_value_new": watermark_value_new,
      "updated_at": now,
  }
  set_clause = ", ".join(
      f"{k} = @{k}" for k in values if k != "run_id")
  dml = f"UPDATE `{ids['job_runs']}` SET {set_clause} WHERE run_id = @run_id"
  _execute_with_retry(_client(config), dml, values)


def _client(config: schema.Config) -> bigquery.Client:
  return bigquery.Client(project=config.tracking.project or config.run.project)


def _execute_with_retry(client: bigquery.Client, dml: str,
                         values: dict) -> None:
  params = [
      bigquery.ScalarQueryParameter(k, _COLUMN_TYPES[k], v)
      for k, v in values.items()
  ]
  job_config = bigquery.QueryJobConfig(query_parameters=params)

  backoff = _INITIAL_BACKOFF_SECONDS
  for attempt in range(1, _MAX_RETRIES + 1):
    try:
      client.query(dml, job_config=job_config).result()
      return
    except gcp_exceptions.BadRequest as e:
      # BigQuery raises 400 for "too many DML statements outstanding" /
      # streaming-buffer conflicts -- both are transient contention, not a
      # malformed query, so they're worth retrying.
      if attempt == _MAX_RETRIES:
        raise
      time.sleep(backoff)
      backoff *= 2
