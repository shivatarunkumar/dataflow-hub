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
"""Base type for control (data-quality) rules, registered via
controls.registry.
"""

import abc
import dataclasses

from dataflow_framework.config import schema


@dataclasses.dataclass
class RuleResult:
  passed: bool
  message: str = ""


class Rule(abc.ABC):
  """One implementation per controls.rules[].rule_type, registered via
  controls.registry.register_rule.
  """

  @abc.abstractmethod
  def evaluate(self, row: dict, rule_config: schema.ControlRuleConfig) -> RuleResult:
    """Evaluates this rule against a single row.

    Args:
      row: the row to check (already transformed).
      rule_config: this rule's config (column, severity, type-specific
        params).

    Returns:
      A RuleResult describing whether the row passed.
    """
    raise NotImplementedError
