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
"""rule_type == "not_null": column must be present and non-empty."""

from dataflow_framework.config import schema
from dataflow_framework.controls.base import Rule, RuleResult
from dataflow_framework.controls.registry import register_rule


@register_rule("not_null")
class NotNullRule(Rule):

  def evaluate(self, row: dict, rule_config: schema.ControlRuleConfig) -> RuleResult:
    value = row.get(rule_config.column)
    if value is None or value == "":
      return RuleResult(False, f"{rule_config.column}: is null/empty")
    return RuleResult(True)
