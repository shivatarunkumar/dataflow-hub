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
"""rule_type == "type_check": params.expected_type is one of string | int |
float | bool | date. Null values pass -- pair with a not_null rule if a
column must also be non-null.
"""

import datetime

from dataflow_framework.config import schema
from dataflow_framework.controls.base import Rule, RuleResult
from dataflow_framework.controls.registry import register_rule

_CHECKS = {
    "string": lambda v: isinstance(v, str),
    "int": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "float": lambda v: isinstance(v, (float, int)) and not isinstance(v, bool),
    "bool": lambda v: isinstance(v, bool),
    "date": lambda v: isinstance(v, datetime.date),
}


@register_rule("type_check")
class TypeCheckRule(Rule):

  def evaluate(self, row: dict, rule_config: schema.ControlRuleConfig) -> RuleResult:
    value = row.get(rule_config.column)
    if value is None:
      return RuleResult(True)

    expected_type = rule_config.params["expected_type"]
    check = _CHECKS.get(expected_type)
    if check is None:
      raise ValueError(
          f"type_check rule {rule_config.name!r}: unsupported "
          f"expected_type {expected_type!r} (known: {sorted(_CHECKS)})")

    if check(value):
      return RuleResult(True)
    return RuleResult(
        False,
        f"{rule_config.column}: expected {expected_type}, got "
        f"{type(value).__name__}={value!r}")
