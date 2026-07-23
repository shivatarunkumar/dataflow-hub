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
"""Pre-flight validation of a resolved Config, run before the Beam pipeline
is built so a bad config fails fast with a readable message instead of
surfacing as an opaque error mid-pipeline-construction.
"""

from dataflow_framework.config import schema


class ConfigValidationError(Exception):
  """Raised with every problem found, not just the first one."""

  def __init__(self, errors: list[str]):
    self.errors = errors
    super().__init__("Invalid config:\n  - " + "\n  - ".join(errors))


def validate(config: schema.Config) -> None:
  """Validates config, raising ConfigValidationError if anything is wrong.

  Args:
    config: the fully merged Config to validate.

  Raises:
    ConfigValidationError: with every problem found.
  """
  errors: list[str] = []
  errors.extend(_validate_source(config.source))
  errors.extend(_validate_target(config.target))
  errors.extend(_validate_load_pattern(config.load_pattern))
  errors.extend(_validate_controls(config.controls))
  errors.extend(_validate_reconciliation(config.reconciliation))
  errors.extend(_validate_registries(config))
  if errors:
    raise ConfigValidationError(errors)


def _validate_source(source: schema.SourceConfig) -> list[str]:
  errors = []
  if source.type == "bigquery":
    if source.bigquery is None:
      errors.append("source.type is 'bigquery' but source.bigquery is not "
                     "set")
    else:
      bq = source.bigquery
      if bq.mode not in ("table", "query"):
        errors.append(
            f"source.bigquery.mode must be 'table' or 'query', got "
            f"{bq.mode!r}")
      if bq.mode == "table" and not bq.table_ref:
        errors.append(
            "source.bigquery.mode is 'table' but table_ref is not set")
      if bq.mode == "query" and not bq.sql_query:
        errors.append(
            "source.bigquery.mode is 'query' but sql_query is not set")
      if bq.table_ref and bq.sql_query:
        errors.append(
            "source.bigquery.table_ref and sql_query are mutually "
            "exclusive -- set exactly one")
  elif source.type == "gcs":
    if source.gcs is None:
      errors.append("source.type is 'gcs' but source.gcs is not set")
    elif not source.gcs.input_path:
      errors.append("source.gcs.input_path is required")
  return errors


def _validate_target(target: schema.TargetConfig) -> list[str]:
  errors = []
  if target.type == "gcs":
    if target.gcs is None:
      errors.append("target.type is 'gcs' but target.gcs is not set")
    else:
      if not target.gcs.output_path:
        errors.append("target.gcs.output_path is required")
      if target.gcs.trailer.enabled and not target.gcs.trailer.template:
        errors.append(
            "target.gcs.trailer.enabled is true but trailer.template is "
            "not set")
      if target.gcs.format == "parquet" and (target.gcs.header.enabled or
                                              target.gcs.trailer.enabled):
        errors.append(
            "target.gcs.format 'parquet' does not support header/trailer "
            "(parquet is self-describing via its embedded schema) -- "
            "disable header.enabled/trailer.enabled or switch format to "
            "'csv'")
  elif target.type == "bigquery":
    if target.bigquery is None:
      errors.append("target.type is 'bigquery' but target.bigquery is not "
                     "set")
    elif not target.bigquery.table_ref:
      errors.append("target.bigquery.table_ref is required")
  return errors


def _validate_load_pattern(
    load_pattern: schema.LoadPatternConfig) -> list[str]:
  errors = []
  if load_pattern.type == "date_range":
    p = load_pattern.params
    if not p.get("start_date") or not p.get("end_date"):
      errors.append(
          "load_pattern.date_range requires both start_date and end_date")
  elif load_pattern.type == "relative_offset":
    if "offset_days" not in load_pattern.params:
      errors.append("load_pattern.relative_offset requires offset_days")
  elif load_pattern.type == "incremental":
    p = load_pattern.params
    if not p.get("watermark_column"):
      errors.append("load_pattern.incremental requires watermark_column")
  return errors


def _validate_controls(controls: schema.ControlsConfig) -> list[str]:
  errors = []
  valid_severities = {"fail", "warn", "quarantine"}
  for rule in controls.rules:
    if rule.severity not in valid_severities:
      errors.append(
          f"controls.rules[{rule.name!r}].severity must be one of "
          f"{sorted(valid_severities)}, got {rule.severity!r}")
  return errors


def _validate_reconciliation(
    reconciliation: schema.ReconciliationConfig) -> list[str]:
  if reconciliation.enabled and reconciliation.method == "checksum":
    return [
        "reconciliation.method 'checksum' is not implemented yet "
        "(Phase 2) -- use 'row_count'"
    ]
  return []


def _validate_registries(config: schema.Config) -> list[str]:
  """Checks every type/rule_type discriminator against its registry.

  Imported lazily (not at module load time) so config/validator.py doesn't
  force-import every connector/rule module just to construct a Config.
  """
  # pylint: disable=import-outside-toplevel
  from dataflow_framework.controls import registry as control_registry
  from dataflow_framework.load_pattern import registry as load_pattern_registry
  from dataflow_framework.sources import registry as source_registry
  from dataflow_framework.targets import registry as target_registry
  from dataflow_framework.transforms import registry as transform_registry

  errors = []
  if config.source.type not in source_registry.SOURCE_REGISTRY:
    errors.append(f"source.type {config.source.type!r} is not registered "
                   f"(known: {sorted(source_registry.SOURCE_REGISTRY)})")
  if config.target.type not in target_registry.TARGET_REGISTRY:
    errors.append(f"target.type {config.target.type!r} is not registered "
                   f"(known: {sorted(target_registry.TARGET_REGISTRY)})")
  if config.load_pattern.type not in load_pattern_registry.LOAD_PATTERN_REGISTRY:
    errors.append(
        f"load_pattern.type {config.load_pattern.type!r} is not "
        f"registered (known: "
        f"{sorted(load_pattern_registry.LOAD_PATTERN_REGISTRY)})")
  for t in config.transformations:
    if t.type not in transform_registry.TRANSFORM_REGISTRY:
      errors.append(f"transformations[].type {t.type!r} is not registered "
                     f"(known: {sorted(transform_registry.TRANSFORM_REGISTRY)})")
  for r in config.controls.rules:
    if r.rule_type not in control_registry.RULE_REGISTRY:
      errors.append(f"controls.rules[{r.name!r}].rule_type {r.rule_type!r} "
                     f"is not registered (known: "
                     f"{sorted(control_registry.RULE_REGISTRY)})")
  return errors
