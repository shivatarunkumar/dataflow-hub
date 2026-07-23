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
"""transformations[].type == "derive": column -> params["expression"],
evaluated with the row's fields as names via simpleeval -- a whitelist-based
evaluator with no builtins and no attribute/method access, not Python's
eval(). Only the small set of helper functions in _SAFE_FUNCTIONS below is
callable, e.g. "date(order_ts)" rather than "order_ts.date()".

Trust boundary: expressions come from job configs, which are authored by
internal teams and go through normal code review before being checked into
this repo -- not arbitrary end-user input. simpleeval is still used (rather
than raw eval) so a typo or copy-pasted expression can't reach outside the
row's own fields.
"""

import datetime

import simpleeval

from dataflow_framework.config import schema
from dataflow_framework.transforms.base import ColumnTransform
from dataflow_framework.transforms.registry import register_transform

_SAFE_FUNCTIONS = {
    "date": lambda v: v.date() if isinstance(v, datetime.datetime) else v,
    "upper": lambda v: str(v).upper(),
    "lower": lambda v: str(v).lower(),
    "concat": lambda *args: "".join(str(a) for a in args),
    "abs": abs,
    "round": round,
}


@register_transform("derive")
class DeriveTransform(ColumnTransform):

  def apply(self, row: dict, transformation: schema.TransformationConfig) -> dict:
    expression = transformation.params["expression"]
    value = simpleeval.simple_eval(
        expression, names=row, functions=_SAFE_FUNCTIONS)
    new_row = dict(row)
    new_row[transformation.column] = value
    return new_row
