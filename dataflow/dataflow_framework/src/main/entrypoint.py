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
"""The framework's public library API. Every per-team thin wrapper (see
dataflow/dataflow_framework/team_wrapper/main.py) calls run_pipeline();
local/dev iteration uses the same function via `python -m
entrypoint --config=... --runner=DirectRunner`.
"""

import argparse
import dataclasses
import datetime
import json
import logging
import sys
import uuid
from typing import Optional

from apache_beam.metrics import MetricsFilter
from apache_beam.options.pipeline_options import (GoogleCloudOptions,
                                                    PipelineOptions,
                                                    StandardOptions,
                                                    WorkerOptions)
from google.cloud import bigquery

import orchestrator
from config import loader, schema, validator
from controls.router import METRICS_NAMESPACE as CONTROLS_NAMESPACE
from load_pattern.registry import get_resolver
from reconciliation.registry import get_validator
from run_context import RunContext
from sources.registry import get_connector
from targets import gcs as gcs_target
from tracking import audit_writer, control_writer
from tracking import ensure as tracking_ensure
from tracking import metadata_writer

_LOGGER = logging.getLogger(__name__)


@dataclasses.dataclass
class RunPipelineResult:
  run_id: str
  job_id: str
  status: str
  reconciliation_status: Optional[str]
  reconciliation_delta: Optional[int]


def build_pipeline(config: schema.Config, pipeline_options: PipelineOptions):
  """Constructs (but does not run) the Beam pipeline from a parsed Config.

  Exposed separately from run_pipeline() for tests/tools that only need
  the pipeline graph (e.g. unit tests using TestPipeline), without the
  tracking/reconciliation side effects a real run performs.
  """
  run_context = RunContext(
      run_id=str(uuid.uuid4()),
      job_name=config.job.name,
      effective_window=get_resolver(config.load_pattern.type).resolve(
          config, lambda: None),
      start_ts=datetime.datetime.now(datetime.timezone.utc),
  )
  return orchestrator.build_pipeline(config, pipeline_options,
                                      run_context).pipeline


def run_pipeline(
    config_path: str,
    argv: Optional[list[str]] = None,
    jinja_variables: Optional[dict[str, str]] = None,
) -> RunPipelineResult:
  """Loads config_path, builds the pipeline, runs it, and drives the full
  tracking/reconciliation lifecycle (job_metadata registration, job_runs
  START/complete, control_rule_results).

  Args:
    config_path: local or gs:// path to a job's YAML config.
    argv: extra Beam pipeline args (e.g. ["--runner=DirectRunner"]).
    jinja_variables: optional Jinja2 substitution variables, see
      config.loader.load_config.

  Returns:
    A RunPipelineResult summarizing the outcome.
  """
  argv = argv or []
  config = loader.load_config(config_path, jinja_variables)
  validator.validate(config)

  ids = tracking_ensure.ensure_tracking_tables(config)
  job_id = metadata_writer.register_if_changed(config, ids)

  watermark_lookup = _make_watermark_lookup(config, ids)
  effective_window = get_resolver(config.load_pattern.type).resolve(
      config, watermark_lookup)

  run_context = RunContext(
      run_id=str(uuid.uuid4()),
      job_name=config.job.name,
      effective_window=effective_window,
      start_ts=datetime.datetime.now(datetime.timezone.utc),
  )
  audit_writer.start_run(config, ids, run_context, job_id)

  try:
    result = _run_and_reconcile(config, ids, run_context, job_id, argv)
  except Exception as e:  # pylint: disable=broad-except
    audit_writer.complete_run(
        config,
        ids,
        run_context.run_id,
        status="FAILED",
        rows_read=None,
        rows_written=None,
        rows_quarantined=None,
        source_row_count=None,
        target_row_count=None,
        reconciliation_delta=None,
        reconciliation_status="ERROR",
        reconciliation_method=config.reconciliation.method,
        reconciliation_details=None,
        error_details=str(e),
        dataflow_job_id=None,
        watermark_value_new=None,
    )
    raise
  return result


def _run_and_reconcile(
    config: schema.Config,
    ids: dict[str, str],
    run_context: RunContext,
    job_id: str,
    argv: list[str],
) -> RunPipelineResult:
  pipeline_options = _build_pipeline_options(config, argv)
  built = orchestrator.build_pipeline(config, pipeline_options, run_context)
  pipeline_result = built.pipeline.run()
  pipeline_result.wait_until_finish()

  rows_read = _read_counter(pipeline_result, orchestrator.METRICS_NAMESPACE,
                             "rows_read")
  rows_written = _read_counter(pipeline_result, orchestrator.METRICS_NAMESPACE,
                                "rows_written")
  rows_quarantined = (
      _read_counter(pipeline_result, CONTROLS_NAMESPACE, "quarantine_hits") +
      _read_counter(pipeline_result, CONTROLS_NAMESPACE, "fail_severity_hits"))
  fail_severity_hits = _read_counter(pipeline_result, CONTROLS_NAMESPACE,
                                      "fail_severity_hits")

  source_row_count = None
  target_row_count = None
  reconciliation_delta = None
  reconciliation_status = "NOT_RUN"
  reconciliation_details = None
  dataflow_job_id = _get_dataflow_job_id(pipeline_result)

  if config.reconciliation.enabled:
    source_connector = get_connector(config.source.type)
    source_row_count = source_connector.count_rows(
        config, run_context.effective_window)

    target_validator = get_validator(config.target.type)
    target_row_count = target_validator.count_rows(config)

    if built.write_result.pending_trailer is not None:
      template_vars = run_context.template_vars()
      template_vars["record_count"] = target_row_count
      gcs_target.finalize_trailer(built.write_result.pending_trailer,
                                   template_vars)

    reconciliation_details = target_validator.validate(
        config, run_context, target_row_count)
    reconciliation_delta = source_row_count - target_row_count
    reconciliation_status = "MATCH" if reconciliation_delta == 0 else "MISMATCH"

  status = "SUCCEEDED"
  if fail_severity_hits > 0:
    status = "FAILED"
  elif rows_quarantined > 0:
    status = "SUCCEEDED_WITH_WARNINGS"

  watermark_value_new = None
  if config.load_pattern.type == "incremental" and status != "FAILED":
    watermark_value_new = run_context.effective_window.end

  control_writer.write_control_results(config, ids, run_context.run_id,
                                        pipeline_result)

  audit_writer.complete_run(
      config,
      ids,
      run_context.run_id,
      status=status,
      rows_read=rows_read,
      rows_written=rows_written,
      rows_quarantined=rows_quarantined,
      source_row_count=source_row_count,
      target_row_count=target_row_count,
      reconciliation_delta=reconciliation_delta,
      reconciliation_status=reconciliation_status,
      reconciliation_method=config.reconciliation.method,
      reconciliation_details=reconciliation_details,
      error_details=None,
      dataflow_job_id=dataflow_job_id,
      watermark_value_new=watermark_value_new,
  )

  return RunPipelineResult(
      run_id=run_context.run_id,
      job_id=job_id,
      status=status,
      reconciliation_status=reconciliation_status,
      reconciliation_delta=reconciliation_delta,
  )


def _build_pipeline_options(config: schema.Config,
                             argv: list[str]) -> PipelineOptions:
  """Maps run.* config fields onto Beam/Dataflow PipelineOptions. A field
  set in config always wins over whatever argv supplied -- config is the
  job's own declared intent; argv (e.g. --runner=DirectRunner for local
  dev) only fills in what config leaves unset.
  """
  options = PipelineOptions(argv)
  run = config.run

  gcp_options = options.view_as(GoogleCloudOptions)
  gcp_options.project = run.project
  if run.region:
    gcp_options.region = run.region
  if run.temp_location:
    gcp_options.temp_location = run.temp_location
  if run.staging_location:
    gcp_options.staging_location = run.staging_location
  if run.dataflow_kms_key:
    gcp_options.dataflow_kms_key = run.dataflow_kms_key
  if run.labels:
    gcp_options.labels = [f"{k}={v}" for k, v in run.labels.items()]
  if run.service_account:
    # Beam defines service_account_email on GoogleCloudOptions, not
    # WorkerOptions, despite it being worker-identity-related.
    gcp_options.service_account_email = run.service_account

  if run.runner:
    options.view_as(StandardOptions).runner = run.runner

  worker_options = options.view_as(WorkerOptions)
  if run.num_workers is not None:
    worker_options.num_workers = run.num_workers
  if run.max_num_workers is not None:
    worker_options.max_num_workers = run.max_num_workers
  if run.machine_type:
    worker_options.machine_type = run.machine_type
  if run.disk_size_gb is not None:
    worker_options.disk_size_gb = run.disk_size_gb
  if run.use_public_ips is not None:
    worker_options.use_public_ips = run.use_public_ips
  if run.subnetwork:
    worker_options.subnetwork = run.subnetwork
  return options


def _get_dataflow_job_id(pipeline_result) -> Optional[str]:
  """DataflowRunner's PipelineResult exposes job_id(); DirectRunner's
  doesn't, so this is None for local runs.
  """
  job_id_method = getattr(pipeline_result, "job_id", None)
  return job_id_method() if callable(job_id_method) else None


def _read_counter(pipeline_result, namespace: str, name: str) -> int:
  results = pipeline_result.metrics().query(
      MetricsFilter().with_namespace(namespace).with_name(name))
  counters = results.get("counters", [])
  return sum(c.committed for c in counters)


def _make_watermark_lookup(config: schema.Config, ids: dict[str, str]):

  def _lookup():
    if config.load_pattern.type != "incremental":
      return None
    client = bigquery.Client(
        project=config.tracking.project or config.run.project)
    query = (
        f"SELECT watermark_value_new FROM `{ids['job_runs']}` "
        f"WHERE job_name = @job_name AND status = 'SUCCEEDED' "
        f"AND watermark_value_new IS NOT NULL "
        f"ORDER BY start_ts DESC LIMIT 1")
    job_config = bigquery.QueryJobConfig(query_parameters=[
        bigquery.ScalarQueryParameter("job_name", "STRING", config.job.name)
    ])
    rows = list(client.query(query, job_config=job_config).result())
    return rows[0]["watermark_value_new"] if rows else None

  return _lookup


def main(raw_args: Optional[list[str]] = None) -> None:
  logging.getLogger().setLevel(logging.INFO)
  raw_args = raw_args if raw_args is not None else sys.argv[1:]

  parser = argparse.ArgumentParser()
  parser.add_argument("--config", required=True)
  parser.add_argument("--jinja_variables", default=None)
  known_args, beam_args = parser.parse_known_args(raw_args)
  jinja_variables = (
      json.loads(known_args.jinja_variables)
      if known_args.jinja_variables else None)
  result = run_pipeline(known_args.config, beam_args, jinja_variables)
  _LOGGER.info("Run %s finished with status=%s reconciliation_status=%s "
               "reconciliation_delta=%s", result.run_id, result.status,
               result.reconciliation_status, result.reconciliation_delta)


if __name__ == "__main__":
  main()
