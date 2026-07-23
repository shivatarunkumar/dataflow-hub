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
"""Registry mapping controls.rules[].rule_type -> Rule. Adding a new rule
type is: write a new module with a @register_rule class, import it below --
nothing else in the framework changes.
"""

from dataflow_framework.controls.base import Rule

RULE_REGISTRY: dict[str, type[Rule]] = {}


def register_rule(name: str):

  def decorator(cls: type[Rule]) -> type[Rule]:
    RULE_REGISTRY[name] = cls
    return cls

  return decorator


def get_rule(name: str) -> Rule:
  return RULE_REGISTRY[name]()


# Importing for registration side effects only.
from dataflow_framework.controls.rules import not_null  # noqa: E402,F401
from dataflow_framework.controls.rules import regex  # noqa: E402,F401
from dataflow_framework.controls.rules import type_check  # noqa: E402,F401
