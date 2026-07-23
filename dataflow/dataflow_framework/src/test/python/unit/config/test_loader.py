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
"""Unit tests for config/loader.py -- environment+job deep-merge, path
derivation, and Jinja resolution.
"""

import pytest

from dataflow_framework.config import loader


def _write(path, content):
  path.parent.mkdir(parents=True, exist_ok=True)
  path.write_text(content)


@pytest.fixture
def configs_dir(tmp_path):
  env_dir = tmp_path / "configs" / "int"
  _write(
      env_dir / "int.yaml", """
environment: "int"
defaults:
  run:
    region: "us-central1"
  tracking:
    project: "default-project"
""")
  job_path = env_dir / "team_jobs" / "job1.yaml"
  _write(
      job_path, """
job:
  name: "job1"
run:
  project: "job-project"
tracking:
  dataset: "job_dataset"
source:
  type: "bigquery"
  bigquery:
    mode: "table"
    table_ref: "p:d.t"
target:
  type: "gcs"
  gcs:
    output_path: "gs://bucket/out/"
load_pattern:
  type: "full"
""")
  return job_path


def test_derive_env_config_path():
  job_path = "dataflow/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml"
  assert loader._derive_env_config_path(
      job_path) == "dataflow/configs/int/int.yaml"


def test_derive_env_config_path_works_on_gcs_uris():
  job_path = "gs://bucket/configs/prd/reporting_team_jobs/job.yaml"
  assert loader._derive_env_config_path(
      job_path) == "gs://bucket/configs/prd/prd.yaml"


def test_env_defaults_are_applied(configs_dir):
  config = loader.load_config(str(configs_dir))

  assert config.environment == "int"
  assert config.run.region == "us-central1"  # from env defaults
  assert config.run.project == "job-project"  # job overrides env
  assert config.tracking.project == "default-project"  # inherited
  assert config.tracking.dataset == "job_dataset"


def test_config_hash_changes_when_content_changes(configs_dir):
  config1 = loader.load_config(str(configs_dir))
  configs_dir.write_text(
      configs_dir.read_text().replace("job-project", "other-project"))
  config2 = loader.load_config(str(configs_dir))

  assert config1.config_hash != config2.config_hash


def test_deep_merge_nested_dicts():
  base = {"a": {"x": 1, "y": 2}, "b": 3}
  override = {"a": {"y": 20, "z": 30}}

  merged = loader._deep_merge(base, override)

  assert merged == {"a": {"x": 1, "y": 20, "z": 30}, "b": 3}
