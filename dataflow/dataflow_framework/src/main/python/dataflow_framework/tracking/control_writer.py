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
"""Writes control_rule_results: one row per rule per run, sourced from the
Beam counters controls.router.ControlsRouterFn recorded during the run.
Append-only, so (like job_metadata) a plain streaming insert is fine.

v1 gap, not hidden: sample_failure_messages is always an empty list. Beam
Metrics counters give per-rule pass/fail counts, not the actual failure
message strings -- capturing a bounded sample of those would need a
separate side-collection (e.g. Sample.FixedSizeGlobally per rule), which
is real pipeline complexity deferred past v1.
"""

import datetime
import json

from apache_beam.metrics import MetricsFilter
from apache_beam.runners.runner import PipelineResult
from google.cloud import bigquery

from dataflow_framework.config import schema
from dataflow_framework.controls import router


def write_control_results(
    config: schema.Config,
    ids: dict[str, str],
    run_id: str,
    pipeline_result: PipelineResult,
) -> None:
  if not config.controls.rules:
    return

  counters = _read_counters(pipeline_result)
  now = datetime.datetime.now(datetime.timezone.utc).isoformat()

  rows = []
  for rule in config.controls.rules:
    rows.append({
        "run_id": run_id,
        "job_name": config.job.name,
        "rule_name": rule.name,
        "column_name": rule.column,
        "rule_type": rule.rule_type,
        "severity": rule.severity,
        "records_evaluated": counters.get(f"{rule.name}_evaluated", 0),
        "records_passed": counters.get(f"{rule.name}_passed", 0),
        "records_failed": counters.get(f"{rule.name}_failed", 0),
        "sample_failure_messages": json.dumps([]),
        "evaluated_at": now,
    })

  client = bigquery.Client(project=config.tracking.project or
                            config.run.project)
  errors = client.insert_rows_json(ids["control_rule_results"], rows)
  if errors:
    raise RuntimeError(f"Failed to write control_rule_results rows: {errors}")


def _read_counters(pipeline_result: PipelineResult) -> dict[str, int]:
  results = pipeline_result.metrics().query(
      MetricsFilter().with_namespace(router.METRICS_NAMESPACE))
  return {
      m.key.metric.name: m.committed for m in results.get("counters", [])
  }
