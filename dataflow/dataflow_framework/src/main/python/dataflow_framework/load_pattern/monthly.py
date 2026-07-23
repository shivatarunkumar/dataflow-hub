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
"""load_pattern.type == "monthly": extract an entire calendar month --
"previous" (default), "current", or an explicit "YYYY-MM".
"""

import datetime

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import (EffectiveWindow,
                                                    LoadPatternResolver,
                                                    WatermarkLookup)
from dataflow_framework.load_pattern.registry import register_load_pattern


def _first_of_month(d: datetime.date) -> datetime.date:
  return d.replace(day=1)


def _add_month(d: datetime.date) -> datetime.date:
  if d.month == 12:
    return d.replace(year=d.year + 1, month=1)
  return d.replace(month=d.month + 1)


@register_load_pattern("monthly")
class MonthlyLoadPatternResolver(LoadPatternResolver):

  def resolve(
      self,
      config: schema.Config,
      watermark_lookup: WatermarkLookup,
  ) -> EffectiveWindow:
    del watermark_lookup  # unused
    params = config.load_pattern.params
    month_spec = params.get("month", "previous")
    today = datetime.datetime.now(datetime.timezone.utc).date()

    if month_spec == "previous":
      this_month_start = _first_of_month(today)
      month_start = _first_of_month(this_month_start -
                                     datetime.timedelta(days=1))
    elif month_spec == "current":
      month_start = _first_of_month(today)
    else:
      # Explicit "YYYY-MM".
      year, month = (int(part) for part in month_spec.split("-"))
      month_start = datetime.date(year, month, 1)

    month_end = _add_month(month_start)
    start = datetime.datetime.combine(
        month_start, datetime.time.min, tzinfo=datetime.timezone.utc)
    end = datetime.datetime.combine(
        month_end, datetime.time.min, tzinfo=datetime.timezone.utc)
    return EffectiveWindow(
        start=start, end=end, window_column=params["column"])
