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
"""Loads a job config by deep-merging an environment defaults file with a
job-specific file, e.g.:

  dataflow/configs/int/int.yaml                          (environment)
  dataflow/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml (job)

Works against local paths and gs:// paths transparently via Beam's
FileSystems, so the exact same code path is used locally (DirectRunner) and
on Dataflow.
"""

import hashlib
import json
from typing import Any, Optional

import jinja2
import yaml
from apache_beam.io.filesystems import FileSystems

from config import schema


def load_config(
    job_config_path: str,
    jinja_variables: Optional[dict[str, str]] = None,
) -> schema.Config:
  """Loads and merges a job config with its environment defaults.

  Args:
    job_config_path: local or gs:// path to a job's YAML file, e.g.
      "dataflow/configs/int/risk_team_jobs/table1_bq_to_gcs.yaml".
    jinja_variables: optional variables for Jinja2 {{ }} substitution in the
      raw config text before YAML parsing, mirroring the yaml-template
      Flex Template's --jinja_variables convention. Only applied when
      non-empty -- see _render_jinja for why leaving it empty is the safe
      default when a config also uses runtime header/trailer templates.

  Returns:
    The fully merged, parsed Config.
  """
  env_config_path = _derive_env_config_path(job_config_path)

  job_raw = _render_jinja(_read_text(job_config_path), jinja_variables)
  env_raw = _render_jinja(_read_text(env_config_path), jinja_variables)

  job_dict = yaml.safe_load(job_raw) or {}
  env_dict = yaml.safe_load(env_raw) or {}

  environment = env_dict.get("environment")
  merged = _deep_merge(env_dict.get("defaults", {}), job_dict)

  config = _config_from_dict(merged)
  config.environment = environment
  config.config_path = job_config_path
  config.config_hash = _hash_config(merged)
  return config


def _read_text(path: str) -> str:
  with FileSystems.open(path) as f:
    return f.read().decode("utf-8")


def _derive_env_config_path(job_config_path: str) -> str:
  """.../configs/<env>/<team>_jobs/<job>.yaml -> .../configs/<env>/<env>.yaml.

  Implemented with plain string splitting (not pathlib) so it works
  identically for local paths and gs:// URIs.
  """
  parts = job_config_path.rstrip("/").split("/")
  env_dir_parts = parts[:-2]  # drop "<job>.yaml" and "<team>_jobs"
  env_name = env_dir_parts[-1]
  return "/".join(env_dir_parts + [f"{env_name}.yaml"])


def _render_jinja(
    raw_text: str,
    jinja_variables: Optional[dict[str, str]],
) -> str:
  """Renders {{ }} placeholders in raw_text using jinja_variables.

  Only applied when jinja_variables is non-empty. Header/trailer templates
  (record_count, job_name, run_id, extract_window_start,
  extract_window_end) also use {{ }} syntax but are resolved later, at
  write time, by the target writer -- not here -- so the safe default is
  to leave the file untouched. If jinja_variables is used on a config that
  also has header/trailer templates, StrictUndefined makes any
  unaccounted-for {{ }} fail the load loudly rather than silently
  rendering as an empty string.
  """
  if not jinja_variables:
    return raw_text
  template = jinja2.Template(raw_text, undefined=jinja2.StrictUndefined)
  return template.render(**jinja_variables)


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str,
                                                                          Any]:
  merged = dict(base)
  for key, value in override.items():
    if (key in merged and isinstance(merged[key], dict) and
        isinstance(value, dict)):
      merged[key] = _deep_merge(merged[key], value)
    else:
      merged[key] = value
  return merged


def _hash_config(merged: dict[str, Any]) -> str:
  stable = json.dumps(merged, sort_keys=True, default=str)
  return hashlib.sha256(stable.encode("utf-8")).hexdigest()


def _config_from_dict(d: dict[str, Any]) -> schema.Config:
  """Hand-written (not reflection-based) construction, section by section,
  so a malformed config fails with a clear KeyError/TypeError pointing at
  the exact section rather than an opaque reflection error.
  """
  job_d = d.get("job", {})
  run_d = d.get("run", {})
  tracking_d = d.get("tracking", {})

  return schema.Config(
      version=d.get("version", 1),
      job=schema.JobInfo(
          name=job_d["name"],
          owner=job_d.get("owner"),
          description=job_d.get("description"),
      ),
      run=schema.RunConfig(
          project=run_d["project"],
          region=run_d.get("region"),
          service_account=run_d.get("service_account"),
          temp_location=run_d.get("temp_location"),
          staging_location=run_d.get("staging_location"),
          runner=run_d.get("runner"),
          num_workers=run_d.get("num_workers"),
          max_num_workers=run_d.get("max_num_workers"),
          machine_type=run_d.get("machine_type"),
          disk_size_gb=run_d.get("disk_size_gb"),
          use_public_ips=run_d.get("use_public_ips"),
          subnetwork=run_d.get("subnetwork"),
          dataflow_kms_key=run_d.get("dataflow_kms_key"),
          labels=run_d.get("labels", {}),
      ),
      tracking=schema.TrackingConfig(
          dataset=tracking_d["dataset"],
          project=tracking_d.get("project"),
          metadata_table=tracking_d.get("metadata_table", "job_metadata"),
          audit_table=tracking_d.get("audit_table", "job_runs"),
          control_table=tracking_d.get("control_table",
                                        "control_rule_results"),
          auto_create_tables=tracking_d.get("auto_create_tables", True),
      ),
      source=_source_from_dict(d["source"]),
      target=_target_from_dict(d["target"]),
      load_pattern=_load_pattern_from_dict(d["load_pattern"]),
      transformations=[
          _transformation_from_dict(t) for t in d.get("transformations", [])
      ],
      controls=_controls_from_dict(d.get("controls", {})),
      reconciliation=_reconciliation_from_dict(d.get("reconciliation", {})),
      orchestration=_orchestration_from_dict(d.get("orchestration", {})),
  )


def _source_from_dict(d: dict[str, Any]) -> schema.SourceConfig:
  bigquery = None
  if "bigquery" in d:
    bq = d["bigquery"]
    bigquery = schema.BigQuerySourceConfig(
        mode=bq["mode"],
        table_ref=bq.get("table_ref"),
        sql_query=bq.get("sql_query"),
        row_restriction=bq.get("row_restriction"),
        selected_fields=bq.get("selected_fields", []),
    )
  gcs = None
  if "gcs" in d:
    g = d["gcs"]
    csv_d = g.get("csv", {})
    schema_d = g.get("schema", {})
    gcs = schema.GcsSourceConfig(
        input_path=g["input_path"],
        format=g.get("format", "csv"),
        csv=schema.GcsCsvReadConfig(
            delimiter=csv_d.get("delimiter", ","),
            has_header=csv_d.get("has_header", True),
        ),
        schema=schema.SourceSchemaConfig(
            source=schema_d.get("source", "explicit"),
            explicit_schema=schema_d.get("explicit_schema", []),
        ),
    )
  return schema.SourceConfig(type=d["type"], bigquery=bigquery, gcs=gcs)


def _target_from_dict(d: dict[str, Any]) -> schema.TargetConfig:
  gcs = None
  if "gcs" in d:
    g = d["gcs"]
    csv_d = g.get("csv", {})
    header_d = g.get("header", {})
    trailer_d = g.get("trailer", {})
    schema_d = g.get("schema", {})
    naming_d = g.get("naming", {})
    gcs = schema.GcsTargetConfig(
        output_path=g["output_path"],
        format=g.get("format", "csv"),
        csv=schema.GcsCsvWriteConfig(delimiter=csv_d.get("delimiter", ",")),
        header=schema.HeaderConfig(
            enabled=header_d.get("enabled", False),
            placement=header_d.get("placement", "same_file"),
            separate_file_suffix=header_d.get("separate_file_suffix",
                                               "_header"),
            include_column_names=header_d.get("include_column_names", True),
            custom_lines=header_d.get("custom_lines", []),
        ),
        trailer=schema.TrailerConfig(
            enabled=trailer_d.get("enabled", False),
            placement=trailer_d.get("placement", "same_file"),
            separate_file_suffix=trailer_d.get("separate_file_suffix",
                                                "_trailer"),
            template=trailer_d.get("template"),
        ),
        schema=schema.TargetSchemaConfig(
            source=schema_d.get("source", "infer_from_source"),
            explicit_schema=schema_d.get("explicit_schema", []),
        ),
        naming=schema.GcsNamingConfig(
            shard_template=naming_d.get("shard_template", "W-P-SS-of-NN"),
            file_prefix=naming_d.get("file_prefix", "part"),
        ),
    )
  bigquery = None
  if "bigquery" in d:
    bq = d["bigquery"]
    schema_d = bq.get("schema", {})
    bigquery = schema.BigQueryTargetConfig(
        table_ref=bq["table_ref"],
        write_disposition=bq.get("write_disposition", "WRITE_APPEND"),
        create_disposition=bq.get("create_disposition", "CREATE_IF_NEEDED"),
        schema=schema.TargetSchemaConfig(
            source=schema_d.get("source", "infer_from_source"),
            explicit_schema=schema_d.get("explicit_schema", []),
        ),
    )
  return schema.TargetConfig(type=d["type"], gcs=gcs, bigquery=bigquery)


def _load_pattern_from_dict(d: dict[str, Any]) -> schema.LoadPatternConfig:
  pattern_type = d["type"]
  params = d.get(pattern_type, {})
  return schema.LoadPatternConfig(type=pattern_type, params=params)


def _transformation_from_dict(
    d: dict[str, Any]) -> schema.TransformationConfig:
  d = dict(d)
  t_type = d.pop("type")
  column = d.pop("column", None)
  return schema.TransformationConfig(type=t_type, column=column, params=d)


def _controls_from_dict(d: dict[str, Any]) -> schema.ControlsConfig:
  # controls.on_failure is the fallback severity for any rule that doesn't
  # declare its own severity.
  on_failure = d.get("on_failure", "quarantine")
  rules = []
  for r in d.get("rules", []):
    r = dict(r)
    rules.append(
        schema.ControlRuleConfig(
            name=r.pop("name"),
            rule_type=r.pop("rule_type"),
            column=r.pop("column", None),
            severity=r.pop("severity", on_failure),
            params=r,
        ))
  return schema.ControlsConfig(on_failure=on_failure, rules=rules)


def _reconciliation_from_dict(
    d: dict[str, Any]) -> schema.ReconciliationConfig:
  return schema.ReconciliationConfig(
      enabled=d.get("enabled", True), method=d.get("method", "row_count"))


def _orchestration_from_dict(
    d: dict[str, Any]) -> schema.OrchestrationConfig:
  airflow_d = d.get("airflow")
  if airflow_d is None:
    return schema.OrchestrationConfig(airflow=None)
  notify_d = airflow_d.get("notify", {}).get("on_failure")
  notify = None
  if notify_d:
    notify = schema.NotifyConfig(
        channel=notify_d.get("channel"), target=notify_d.get("target"))
  return schema.OrchestrationConfig(
      airflow=schema.AirflowOrchestrationConfig(
          dag_id=airflow_d.get("dag_id"),
          schedule_interval=airflow_d.get("schedule_interval"),
          start_date=airflow_d.get("start_date"),
          retries=airflow_d.get("retries", 0),
          retry_delay_minutes=airflow_d.get("retry_delay_minutes", 5),
          sla_minutes=airflow_d.get("sla_minutes"),
          depends_on=airflow_d.get("depends_on", []),
          tags=airflow_d.get("tags", []),
          notify_on_failure=notify,
      ))
