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
"""Unit tests for entrypoint._build_pipeline_options -- run.* config fields
mapping onto Beam/Dataflow PipelineOptions.
"""

from apache_beam.options.pipeline_options import (GoogleCloudOptions,
                                                    StandardOptions,
                                                    WorkerOptions)

import entrypoint
from config import schema


def _config(run: schema.RunConfig) -> schema.Config:
  return schema.Config(
      version=1,
      job=schema.JobInfo(name="job1"),
      run=run,
      tracking=schema.TrackingConfig(dataset="d"),
      source=schema.SourceConfig(type="gcs"),
      target=schema.TargetConfig(type="gcs"),
      load_pattern=schema.LoadPatternConfig(type="full"),
  )


def test_all_run_fields_map_onto_pipeline_options():
  run = schema.RunConfig(
      project="proj",
      region="us-central1",
      service_account="sa@proj.iam.gserviceaccount.com",
      temp_location="gs://bucket/tmp",
      staging_location="gs://bucket/staging",
      runner="DataflowRunner",
      num_workers=2,
      max_num_workers=10,
      machine_type="n1-standard-4",
      disk_size_gb=50,
      use_public_ips=False,
      subnetwork="regions/us-central1/subnetworks/my-subnet",
      dataflow_kms_key="projects/p/locations/l/keyRings/r/cryptoKeys/k",
      labels={"team": "risk", "env": "int"},
  )

  options = entrypoint._build_pipeline_options(_config(run), [])

  gcp_options = options.view_as(GoogleCloudOptions)
  assert gcp_options.project == "proj"
  assert gcp_options.region == "us-central1"
  assert gcp_options.temp_location == "gs://bucket/tmp"
  assert gcp_options.staging_location == "gs://bucket/staging"
  assert gcp_options.dataflow_kms_key == (
      "projects/p/locations/l/keyRings/r/cryptoKeys/k")
  assert sorted(gcp_options.labels) == ["env=int", "team=risk"]
  assert gcp_options.service_account_email == (
      "sa@proj.iam.gserviceaccount.com")

  assert options.view_as(StandardOptions).runner == "DataflowRunner"

  worker_options = options.view_as(WorkerOptions)
  assert worker_options.num_workers == 2
  assert worker_options.max_num_workers == 10
  assert worker_options.machine_type == "n1-standard-4"
  assert worker_options.disk_size_gb == 50
  assert worker_options.use_public_ips is False
  assert worker_options.subnetwork == (
      "regions/us-central1/subnetworks/my-subnet")


def test_unset_run_fields_leave_argv_runner_untouched():
  run = schema.RunConfig(project="proj")

  options = entrypoint._build_pipeline_options(
      _config(run), ["--runner=DirectRunner"])

  assert options.view_as(StandardOptions).runner == "DirectRunner"
  assert options.view_as(WorkerOptions).num_workers is None


def test_config_runner_overrides_argv_runner():
  run = schema.RunConfig(project="proj", runner="DataflowRunner")

  options = entrypoint._build_pipeline_options(
      _config(run), ["--runner=DirectRunner"])

  assert options.view_as(StandardOptions).runner == "DataflowRunner"
