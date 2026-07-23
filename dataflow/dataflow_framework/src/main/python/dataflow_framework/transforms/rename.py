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
"""transformations[].type == "rename": column -> params["to"]."""

from dataflow_framework.config import schema
from dataflow_framework.transforms.base import ColumnTransform
from dataflow_framework.transforms.registry import register_transform


@register_transform("rename")
class RenameTransform(ColumnTransform):

  def apply(self, row: dict, transformation: schema.TransformationConfig) -> dict:
    new_row = dict(row)
    if transformation.column in new_row:
      new_row[transformation.params["to"]] = new_row.pop(transformation.column)
    return new_row
