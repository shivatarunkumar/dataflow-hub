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
"""Unit tests for controls/rules/{type_check,not_null,regex}.py."""

from dataflow_framework.config.schema import ControlRuleConfig
from dataflow_framework.controls.rules.not_null import NotNullRule
from dataflow_framework.controls.rules.regex import RegexRule
from dataflow_framework.controls.rules.type_check import TypeCheckRule


def test_type_check_passes_on_matching_type():
  rule = TypeCheckRule()
  config = ControlRuleConfig(
      name="r", rule_type="type_check", column="amount",
      params={"expected_type": "float"})

  assert rule.evaluate({"amount": 1.5}, config).passed is True


def test_type_check_fails_on_mismatched_type():
  rule = TypeCheckRule()
  config = ControlRuleConfig(
      name="r", rule_type="type_check", column="amount",
      params={"expected_type": "float"})

  result = rule.evaluate({"amount": "not-a-float"}, config)

  assert result.passed is False
  assert "amount" in result.message


def test_type_check_null_value_passes():
  rule = TypeCheckRule()
  config = ControlRuleConfig(
      name="r", rule_type="type_check", column="amount",
      params={"expected_type": "float"})

  assert rule.evaluate({"amount": None}, config).passed is True


def test_not_null_fails_on_none_and_empty_string():
  rule = NotNullRule()
  config = ControlRuleConfig(name="r", rule_type="not_null", column="id")

  assert rule.evaluate({"id": None}, config).passed is False
  assert rule.evaluate({"id": ""}, config).passed is False
  assert rule.evaluate({"id": "1"}, config).passed is True


def test_regex_matches_full_string():
  rule = RegexRule()
  config = ControlRuleConfig(
      name="r", rule_type="regex", column="code",
      params={"pattern": r"[A-Z]{2}\d{4}"})

  assert rule.evaluate({"code": "AB1234"}, config).passed is True
  assert rule.evaluate({"code": "AB123"}, config).passed is False
  assert rule.evaluate({"code": "xAB1234"}, config).passed is False
