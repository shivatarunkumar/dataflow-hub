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
"""Runs every configured control rule against each row and routes it to one
of four tagged outputs based on the *worst* severity among the rules that
failed:

  PASS       -- every rule passed.
  WARN       -- only warn-severity rules failed; row still flows to target.
  QUARANTINE -- a quarantine-severity rule failed; row routed to a
                format-appropriate quarantine sink instead of the target.
  FAIL       -- a fail-severity rule failed; row is quarantined like
                QUARANTINE, but also increments the fail_severity_hits
                metric the launcher checks post-run to mark job_runs
                FAILED. v1 does not abort the job mid-flight on this --
                see dataflow/docs/config-reference.md.

Per-rule pass/fail counts are recorded as Beam metrics so the launcher can
read them back after the pipeline completes and write control_rule_results.
"""

import apache_beam as beam
from apache_beam.metrics import Metrics

from dataflow_framework.config import schema
from dataflow_framework.controls.registry import get_rule

PASS_TAG = "pass"
WARN_TAG = "warn"
QUARANTINE_TAG = "quarantine"
FAIL_TAG = "fail"

_ALL_TAGS = (PASS_TAG, WARN_TAG, QUARANTINE_TAG, FAIL_TAG)
_SEVERITY_RANK = {WARN_TAG: 1, QUARANTINE_TAG: 2, FAIL_TAG: 3}
METRICS_NAMESPACE = "controls"


class ControlsRouterFn(beam.DoFn):

  def __init__(self, rules: list[schema.ControlRuleConfig]):
    self._rule_configs = rules

  def setup(self):
    self._rules = [(rc, get_rule(rc.rule_type)) for rc in self._rule_configs]

  def process(self, row: dict):
    worst_severity = None
    for rule_config, rule in self._rules:
      Metrics.counter(METRICS_NAMESPACE,
                       f"{rule_config.name}_evaluated").inc()
      result = rule.evaluate(row, rule_config)
      if result.passed:
        Metrics.counter(METRICS_NAMESPACE, f"{rule_config.name}_passed").inc()
        continue
      Metrics.counter(METRICS_NAMESPACE, f"{rule_config.name}_failed").inc()
      severity = rule_config.severity
      if (worst_severity is None or
          _SEVERITY_RANK[severity] > _SEVERITY_RANK[worst_severity]):
        worst_severity = severity

    if worst_severity is None:
      yield beam.pvalue.TaggedOutput(PASS_TAG, row)
    elif worst_severity == WARN_TAG:
      Metrics.counter(METRICS_NAMESPACE, "warn_hits").inc()
      yield beam.pvalue.TaggedOutput(WARN_TAG, row)
    elif worst_severity == QUARANTINE_TAG:
      Metrics.counter(METRICS_NAMESPACE, "quarantine_hits").inc()
      yield beam.pvalue.TaggedOutput(QUARANTINE_TAG, row)
    else:
      Metrics.counter(METRICS_NAMESPACE, "fail_severity_hits").inc()
      yield beam.pvalue.TaggedOutput(FAIL_TAG, row)


def apply_controls(rows: beam.PCollection, config: schema.Config):
  """Routes rows through ControlsRouterFn.

  Returns:
    A tagged PCollectionTuple with keys PASS_TAG/WARN_TAG/QUARANTINE_TAG/
    FAIL_TAG (see the module-level constants above).
  """
  return (
      rows
      | "RouteControls" >> beam.ParDo(ControlsRouterFn(
          config.controls.rules)).with_outputs(*_ALL_TAGS))
