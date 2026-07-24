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
"""Config data model for dataflow_framework.

Every field here corresponds 1:1 to a key in a job's YAML config (see
dataflow/docs/config-reference.md). ``source.type`` / ``target.type`` /
``transformations[].type`` / ``controls.rules[].rule_type`` /
``load_pattern.type`` are all discriminators resolved through the registries
in their respective modules -- adding a new source, target, transform, rule,
or load pattern never requires touching this file.
"""

import dataclasses
from typing import Any, Optional


@dataclasses.dataclass
class JobInfo:
  """Identity of the job, as declared in ``job:``."""
  name: str
  owner: Optional[str] = None
  description: Optional[str] = None


@dataclasses.dataclass
class RunConfig:
  """GCP execution context, as declared in ``run:``. Every optional field
  maps 1:1 onto a Beam/Dataflow PipelineOptions field (see
  entrypoint._build_pipeline_options) -- unset fields let the runner's own
  default apply.
  """
  project: str
  region: Optional[str] = None
  service_account: Optional[str] = None
  temp_location: Optional[str] = None
  staging_location: Optional[str] = None
  runner: Optional[str] = None  # "DirectRunner" | "DataflowRunner" | ...
  num_workers: Optional[int] = None
  max_num_workers: Optional[int] = None
  machine_type: Optional[str] = None
  disk_size_gb: Optional[int] = None
  use_public_ips: Optional[bool] = None
  subnetwork: Optional[str] = None
  dataflow_kms_key: Optional[str] = None
  labels: dict[str, str] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class TrackingConfig:
  """Where this job's own job_metadata/job_runs/control_rule_results tables
  live, as declared in ``tracking:``. ``dataset`` has no framework-wide
  default -- every team must own that choice explicitly.
  """
  dataset: str
  project: Optional[str] = None
  metadata_table: str = "job_metadata"
  audit_table: str = "job_runs"
  control_table: str = "control_rule_results"
  auto_create_tables: bool = True


@dataclasses.dataclass
class BigQuerySourceConfig:
  """``source.bigquery`` -- table-mode or query-mode BigQuery read."""
  mode: str  # "table" | "query"
  table_ref: Optional[str] = None
  sql_query: Optional[str] = None
  row_restriction: Optional[str] = None
  selected_fields: list[str] = dataclasses.field(default_factory=list)


@dataclasses.dataclass
class GcsCsvReadConfig:
  """``source.gcs.csv`` -- how to parse delimited source files."""
  delimiter: str = ","
  has_header: bool = True


@dataclasses.dataclass
class SourceSchemaConfig:
  """``source.gcs.schema`` -- how to determine the source's row schema."""
  source: str = "explicit"  # "explicit" | "infer"
  explicit_schema: list[dict[str, str]] = dataclasses.field(
      default_factory=list)


@dataclasses.dataclass
class GcsSourceConfig:
  """``source.gcs`` -- file-pattern read from GCS."""
  input_path: str
  format: str = "csv"  # "csv" | "parquet"
  csv: GcsCsvReadConfig = dataclasses.field(default_factory=GcsCsvReadConfig)
  schema: SourceSchemaConfig = dataclasses.field(
      default_factory=SourceSchemaConfig)


@dataclasses.dataclass
class SourceConfig:
  """``source:`` -- discriminated by ``type``, resolved via SOURCE_REGISTRY."""
  type: str
  bigquery: Optional[BigQuerySourceConfig] = None
  gcs: Optional[GcsSourceConfig] = None


@dataclasses.dataclass
class TransformationConfig:
  """One entry of ``transformations:`` -- discriminated by ``type``,
  resolved via TRANSFORM_REGISTRY. ``params`` holds whatever fields that
  specific transform type needs (e.g. ``to`` for rename, ``to_type`` for
  cast, ``expression`` for derive).
  """
  type: str
  column: Optional[str] = None
  params: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class HeaderConfig:
  """``target.gcs.header`` -- header line(s) for delimited-text targets."""
  enabled: bool = False
  placement: str = "same_file"  # "same_file" | "separate_file"
  separate_file_suffix: str = "_header"
  include_column_names: bool = True
  custom_lines: list[str] = dataclasses.field(default_factory=list)


@dataclasses.dataclass
class TrailerConfig:
  """``target.gcs.trailer`` -- customizable trailer for delimited-text
  targets. ``template`` supports placeholders resolved at write time:
  record_count, job_name, run_id, extract_window_start, extract_window_end.
  """
  enabled: bool = False
  placement: str = "same_file"  # "same_file" | "separate_file"
  separate_file_suffix: str = "_trailer"
  template: Optional[str] = None


@dataclasses.dataclass
class GcsCsvWriteConfig:
  """``target.gcs.csv`` -- how to format delimited output files."""
  delimiter: str = ","


@dataclasses.dataclass
class GcsNamingConfig:
  """``target.gcs.naming`` -- output filename convention."""
  shard_template: str = "W-P-SS-of-NN"
  file_prefix: str = "part"


@dataclasses.dataclass
class TargetSchemaConfig:
  """``target.*.schema`` -- how to determine the target's row schema."""
  source: str = "infer_from_source"  # "infer_from_source" | "explicit"
  explicit_schema: list[dict[str, str]] = dataclasses.field(
      default_factory=list)


@dataclasses.dataclass
class GcsTargetConfig:
  """``target.gcs`` -- file write to GCS."""
  output_path: str
  format: str = "csv"  # "csv" | "parquet"
  csv: GcsCsvWriteConfig = dataclasses.field(
      default_factory=GcsCsvWriteConfig)
  header: HeaderConfig = dataclasses.field(default_factory=HeaderConfig)
  trailer: TrailerConfig = dataclasses.field(default_factory=TrailerConfig)
  schema: TargetSchemaConfig = dataclasses.field(
      default_factory=TargetSchemaConfig)
  naming: GcsNamingConfig = dataclasses.field(default_factory=GcsNamingConfig)


@dataclasses.dataclass
class BigQueryTargetConfig:
  """``target.bigquery`` -- table write to BigQuery."""
  table_ref: str
  write_disposition: str = "WRITE_APPEND"
  create_disposition: str = "CREATE_IF_NEEDED"
  schema: TargetSchemaConfig = dataclasses.field(
      default_factory=TargetSchemaConfig)


@dataclasses.dataclass
class TargetConfig:
  """``target:`` -- discriminated by ``type``, resolved via TARGET_REGISTRY."""
  type: str
  gcs: Optional[GcsTargetConfig] = None
  bigquery: Optional[BigQueryTargetConfig] = None


@dataclasses.dataclass
class LoadPatternConfig:
  """``load_pattern:`` -- discriminated by ``type``, resolved via
  LOAD_PATTERN_REGISTRY. ``params`` holds whatever fields that specific
  pattern needs (e.g. ``start_date``/``end_date`` for date_range,
  ``offset_days`` for relative_offset).
  """
  type: str
  params: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class ControlRuleConfig:
  """One entry of ``controls.rules:`` -- discriminated by ``rule_type``,
  resolved via RULE_REGISTRY. ``params`` holds rule-specific fields (e.g.
  ``expected_type`` for type_check, ``pattern`` for regex).
  """
  name: str
  rule_type: str
  column: Optional[str] = None
  severity: str = "warn"  # "fail" | "warn" | "quarantine"
  params: dict[str, Any] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class ControlsConfig:
  """``controls:`` -- the full set of data-quality rules for this job."""
  on_failure: str = "quarantine"
  rules: list[ControlRuleConfig] = dataclasses.field(default_factory=list)


@dataclasses.dataclass
class ReconciliationConfig:
  """``reconciliation:`` -- whether/how to compare source vs target counts."""
  enabled: bool = True
  method: str = "row_count"  # "row_count" | "checksum" (checksum deferred)


@dataclasses.dataclass
class NotifyConfig:
  """``orchestration.airflow.notify.on_failure``."""
  channel: Optional[str] = None
  target: Optional[str] = None


@dataclasses.dataclass
class AirflowOrchestrationConfig:
  """``orchestration.airflow:`` -- consumed by generate_dag_manifest.py,
  never read by the pipeline itself at run time.
  """
  dag_id: Optional[str] = None
  schedule_interval: Optional[str] = None
  start_date: Optional[str] = None
  retries: int = 0
  retry_delay_minutes: int = 5
  sla_minutes: Optional[int] = None
  depends_on: list[str] = dataclasses.field(default_factory=list)
  tags: list[str] = dataclasses.field(default_factory=list)
  notify_on_failure: Optional[NotifyConfig] = None


@dataclasses.dataclass
class OrchestrationConfig:
  """``orchestration:``."""
  airflow: Optional[AirflowOrchestrationConfig] = None


@dataclasses.dataclass
class Config:
  """The fully resolved (environment defaults + job file, deep-merged)
  configuration for a single job run. See config/loader.py for how this is
  constructed and config/validator.py for pre-flight validation.
  """
  version: int
  job: JobInfo
  run: RunConfig
  tracking: TrackingConfig
  source: SourceConfig
  target: TargetConfig
  load_pattern: LoadPatternConfig
  transformations: list[TransformationConfig] = dataclasses.field(
      default_factory=list)
  controls: ControlsConfig = dataclasses.field(default_factory=ControlsConfig)
  reconciliation: ReconciliationConfig = dataclasses.field(
      default_factory=ReconciliationConfig)
  orchestration: OrchestrationConfig = dataclasses.field(
      default_factory=OrchestrationConfig)

  # Populated by the loader, not read from the YAML files directly.
  environment: Optional[str] = None
  config_path: Optional[str] = None
  config_hash: Optional[str] = None
