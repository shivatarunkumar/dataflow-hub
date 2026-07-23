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
"""Base type for column transforms, registered via transforms.registry."""

import abc

from dataflow_framework.config import schema


class ColumnTransform(abc.ABC):
  """One implementation per transformations[].type, registered via
  transforms.registry.register_transform.
  """

  @abc.abstractmethod
  def apply(self, row: dict, transformation: schema.TransformationConfig) -> dict:
    """Applies this transform to a single row.

    Args:
      row: the input row.
      transformation: this transform's config (column + type-specific
        params).

    Returns:
      A new row with the transform applied. Must not mutate ``row``.
    """
    raise NotImplementedError
