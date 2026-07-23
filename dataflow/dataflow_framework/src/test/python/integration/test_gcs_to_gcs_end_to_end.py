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
"""End-to-end test of the full pipeline shape -- read, transform, controls
routing, write with header/trailer, and reconciliation -- run for real via
DirectRunner against local files. Deliberately uses source.type=gcs and
target.type=gcs with local paths (not gs://) so it needs no GCP credentials
at all: Beam's FileSystems abstraction treats local and gs:// paths
identically, so this exercises the exact same code paths a real GCS run
would use.

BigQuery-backed connectors (sources/targets/tracking/reconciliation) are
not covered here since they require live GCP credentials -- see
dataflow/docs/deployment-guide.md for how to run those against a real
project.
"""

import datetime
import uuid

from apache_beam.options.pipeline_options import PipelineOptions

from dataflow_framework import orchestrator
from dataflow_framework.config import loader, validator
from dataflow_framework.load_pattern.registry import get_resolver
from dataflow_framework.reconciliation.registry import get_validator
from dataflow_framework.run_context import RunContext
from dataflow_framework.sources.registry import get_connector
from dataflow_framework.targets.gcs import finalize_trailer

_JOB_YAML = """
version: 1
job:
  name: "test_gcs_to_gcs"
run:
  project: "test-project"
tracking:
  dataset: "unused"
  auto_create_tables: false
source:
  type: "gcs"
  gcs:
    input_path: "{input_path}"
    format: "csv"
    csv: {{ delimiter: ",", has_header: true }}
    schema:
      source: "explicit"
      explicit_schema:
        - {{ name: "order_id", type: "STRING" }}
        - {{ name: "amount", type: "STRING" }}
transformations:
  - type: "cast"
    column: "amount"
    to_type: "float"
target:
  type: "gcs"
  gcs:
    output_path: "{output_path}"
    format: "csv"
    csv: {{ delimiter: "," }}
    header:
      enabled: true
      placement: "same_file"
      include_column_names: true
    trailer:
      enabled: true
      placement: "same_file"
      template: "TRL|{{{{ record_count }}}}|{{{{ job_name }}}}"
    schema:
      source: "explicit"
      explicit_schema:
        - {{ name: "order_id", type: "STRING" }}
        - {{ name: "amount", type: "STRING" }}
    naming:
      file_prefix: "part"
load_pattern:
  type: "full"
controls:
  on_failure: "quarantine"
  rules:
    - name: "order_id_not_null"
      column: "order_id"
      rule_type: "not_null"
      severity: "fail"
reconciliation:
  enabled: false
"""

_ENV_YAML = 'environment: "test"\ndefaults: {}\n'


def _write_configs(tmp_path, input_path, output_path):
  configs_dir = tmp_path / "configs" / "test"
  configs_dir.mkdir(parents=True)
  (configs_dir / "test.yaml").write_text(_ENV_YAML)
  job_dir = configs_dir / "team_jobs"
  job_dir.mkdir()
  job_path = job_dir / "job.yaml"
  job_path.write_text(
      _JOB_YAML.format(
          input_path=str(input_path), output_path=str(output_path) + "/"))
  return job_path


def test_full_pipeline_read_transform_controls_write_reconcile(tmp_path):
  input_path = tmp_path / "in" / "input.csv"
  input_path.parent.mkdir(parents=True)
  input_path.write_text(
      "order_id,amount\n1,10.5\n2,15.25\n,20.0\n")  # row 3: blank order_id

  output_dir = tmp_path / "out"
  output_dir.mkdir()

  job_path = _write_configs(tmp_path, input_path, output_dir)

  config = loader.load_config(str(job_path))
  validator.validate(config)

  effective_window = get_resolver(config.load_pattern.type).resolve(
      config, lambda: None)
  run_context = RunContext(
      run_id=str(uuid.uuid4()),
      job_name=config.job.name,
      effective_window=effective_window,
      start_ts=datetime.datetime.now(datetime.timezone.utc),
  )

  source_count = get_connector(config.source.type).count_rows(
      config, effective_window)
  assert source_count == 3

  options = PipelineOptions(["--runner=DirectRunner"])
  built = orchestrator.build_pipeline(config, options, run_context)
  result = built.pipeline.run()
  result.wait_until_finish()

  target_validator = get_validator(config.target.type)
  target_count = target_validator.count_rows(config)
  assert target_count == 2  # the blank-order_id row was quarantined

  assert built.write_result.pending_trailer is not None
  template_vars = run_context.template_vars()
  template_vars["record_count"] = target_count
  finalize_trailer(built.write_result.pending_trailer, template_vars)

  detail = target_validator.validate(config, run_context, target_count)
  assert detail["existence_check"] == "PASS"
  assert detail["trailer_self_consistency"] == "PASS"
  assert detail["empty_files"] == []

  main_content = (output_dir / "part.csv").read_text()
  assert "1,10.5" in main_content
  assert "2,15.25" in main_content
  assert "TRL|2|test_gcs_to_gcs" in main_content

  quarantine_files = list((output_dir / "_quarantine").glob("*.csv"))
  assert len(quarantine_files) == 1
  assert ",20.0" in quarantine_files[0].read_text()
