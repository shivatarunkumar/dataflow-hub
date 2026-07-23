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
"""Registry mapping target.type -> TargetValidator. Adding validation for a
new target type is: write a new module with a @register_validator class,
import it below -- nothing else in the framework changes.
"""

from dataflow_framework.reconciliation.base import TargetValidator

TARGET_VALIDATOR_REGISTRY: dict[str, type[TargetValidator]] = {}


def register_validator(name: str):

  def decorator(cls: type[TargetValidator]) -> type[TargetValidator]:
    TARGET_VALIDATOR_REGISTRY[name] = cls
    return cls

  return decorator


def get_validator(name: str) -> TargetValidator:
  return TARGET_VALIDATOR_REGISTRY[name]()


# Importing for registration side effects only.
from dataflow_framework.reconciliation import bigquery_target_validator  # noqa: E402,F401
from dataflow_framework.reconciliation import gcs_file_validator  # noqa: E402,F401
