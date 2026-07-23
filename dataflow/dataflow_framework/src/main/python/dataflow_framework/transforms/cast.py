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
"""transformations[].type == "cast": column -> params["to_type"], one of
string | int | float | bool | date.
"""

import datetime

from dataflow_framework.config import schema
from dataflow_framework.transforms.base import ColumnTransform
from dataflow_framework.transforms.registry import register_transform

_CASTERS = {
    "string": str,
    "int": lambda v: int(float(v)),
    "float": float,
    "bool": lambda v: str(v).strip().lower() in ("true", "1", "yes"),
    "date": lambda v: v if isinstance(v, datetime.date) else
                       datetime.date.fromisoformat(str(v)),
}


@register_transform("cast")
class CastTransform(ColumnTransform):

  def apply(self, row: dict, transformation: schema.TransformationConfig) -> dict:
    to_type = transformation.params["to_type"]
    if to_type not in _CASTERS:
      raise ValueError(
          f"cast transform: unsupported to_type {to_type!r} (known: "
          f"{sorted(_CASTERS)})")
    new_row = dict(row)
    value = new_row.get(transformation.column)
    if value is not None:
      new_row[transformation.column] = _CASTERS[to_type](value)
    return new_row
