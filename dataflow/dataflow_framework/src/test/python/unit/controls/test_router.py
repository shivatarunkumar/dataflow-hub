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
"""Unit tests for controls/router.py -- the PASS/WARN/QUARANTINE/FAIL
tagged-output routing that realizes the "controls" feature.
"""

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from dataflow_framework.config.schema import ControlRuleConfig, ControlsConfig, \
    Config, JobInfo, RunConfig, TrackingConfig, SourceConfig, TargetConfig, \
    LoadPatternConfig
from dataflow_framework.controls import router


def _config_with_rules(rules):
  return Config(
      version=1,
      job=JobInfo(name="test"),
      run=RunConfig(project="p"),
      tracking=TrackingConfig(dataset="d"),
      source=SourceConfig(type="bigquery"),
      target=TargetConfig(type="gcs"),
      load_pattern=LoadPatternConfig(type="full"),
      controls=ControlsConfig(rules=rules),
  )


def test_row_with_no_failed_rules_is_pass():
  rules = [
      ControlRuleConfig(
          name="not_null_id", rule_type="not_null", column="id",
          severity="fail")
  ]
  config = _config_with_rules(rules)

  with TestPipeline() as p:
    rows = p | beam.Create([{"id": "1"}])
    tagged = router.apply_controls(rows, config)
    assert_that(tagged[router.PASS_TAG], equal_to([{"id": "1"}]),
                label="pass")
    assert_that(tagged[router.QUARANTINE_TAG], equal_to([]), label="quar")
    assert_that(tagged[router.FAIL_TAG], equal_to([]), label="fail")


def test_fail_severity_routes_to_fail_tag():
  rules = [
      ControlRuleConfig(
          name="not_null_id", rule_type="not_null", column="id",
          severity="fail")
  ]
  config = _config_with_rules(rules)

  with TestPipeline() as p:
    rows = p | beam.Create([{"id": None}])
    tagged = router.apply_controls(rows, config)
    assert_that(tagged[router.FAIL_TAG], equal_to([{"id": None}]),
                label="fail")
    assert_that(tagged[router.PASS_TAG], equal_to([]), label="pass")


def test_warn_severity_still_flows_to_target():
  rules = [
      ControlRuleConfig(
          name="soft_check", rule_type="not_null", column="id",
          severity="warn")
  ]
  config = _config_with_rules(rules)

  with TestPipeline() as p:
    rows = p | beam.Create([{"id": None}])
    tagged = router.apply_controls(rows, config)
    assert_that(tagged[router.WARN_TAG], equal_to([{"id": None}]),
                label="warn")


def test_worst_severity_wins_when_multiple_rules_fail():
  rules = [
      ControlRuleConfig(
          name="warn_rule", rule_type="not_null", column="a",
          severity="warn"),
      ControlRuleConfig(
          name="fail_rule", rule_type="not_null", column="b",
          severity="fail"),
  ]
  config = _config_with_rules(rules)

  with TestPipeline() as p:
    rows = p | beam.Create([{"a": None, "b": None}])
    tagged = router.apply_controls(rows, config)
    assert_that(
        tagged[router.FAIL_TAG], equal_to([{
            "a": None,
            "b": None
        }]), label="fail")
