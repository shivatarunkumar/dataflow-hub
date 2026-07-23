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
"""Registry mapping load_pattern.type -> LoadPatternResolver. Adding a new
load pattern is: write a new module with a @register_load_pattern class,
import it below -- nothing else in the framework changes.
"""

from dataflow_framework.load_pattern.base import LoadPatternResolver

LOAD_PATTERN_REGISTRY: dict[str, type[LoadPatternResolver]] = {}


def register_load_pattern(name: str):

  def decorator(cls: type[LoadPatternResolver]) -> type[LoadPatternResolver]:
    LOAD_PATTERN_REGISTRY[name] = cls
    return cls

  return decorator


def get_resolver(name: str) -> LoadPatternResolver:
  return LOAD_PATTERN_REGISTRY[name]()


# Importing for registration side effects only.
from dataflow_framework.load_pattern import date_range  # noqa: E402,F401
from dataflow_framework.load_pattern import full  # noqa: E402,F401
from dataflow_framework.load_pattern import incremental  # noqa: E402,F401
from dataflow_framework.load_pattern import monthly  # noqa: E402,F401
from dataflow_framework.load_pattern import relative_offset  # noqa: E402,F401
