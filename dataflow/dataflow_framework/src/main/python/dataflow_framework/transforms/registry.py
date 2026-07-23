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
"""Registry mapping transformations[].type -> ColumnTransform. Adding a new
transform is: write a new module with a @register_transform class, import
it below -- nothing else in the framework changes.
"""

from dataflow_framework.transforms.base import ColumnTransform

TRANSFORM_REGISTRY: dict[str, type[ColumnTransform]] = {}


def register_transform(name: str):

  def decorator(cls: type[ColumnTransform]) -> type[ColumnTransform]:
    TRANSFORM_REGISTRY[name] = cls
    return cls

  return decorator


def get_transform(name: str) -> ColumnTransform:
  return TRANSFORM_REGISTRY[name]()


# Importing for registration side effects only.
from dataflow_framework.transforms import cast  # noqa: E402,F401
from dataflow_framework.transforms import derive  # noqa: E402,F401
from dataflow_framework.transforms import rename  # noqa: E402,F401
