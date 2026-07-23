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
"""load_pattern.type == "date_range": explicit [start_date, end_date]
(inclusive of end_date) window on a declared column.
"""

import datetime

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import (EffectiveWindow,
                                                    LoadPatternResolver,
                                                    WatermarkLookup)
from dataflow_framework.load_pattern.registry import register_load_pattern


@register_load_pattern("date_range")
class DateRangeLoadPatternResolver(LoadPatternResolver):

  def resolve(
      self,
      config: schema.Config,
      watermark_lookup: WatermarkLookup,
  ) -> EffectiveWindow:
    del watermark_lookup  # unused
    params = config.load_pattern.params
    start = datetime.datetime.fromisoformat(params["start_date"]).replace(
        tzinfo=datetime.timezone.utc)
    # end_date is inclusive in config, so the exclusive window end is the
    # day after end_date at midnight.
    end_date = datetime.datetime.fromisoformat(params["end_date"])
    end = (end_date + datetime.timedelta(days=1)).replace(
        tzinfo=datetime.timezone.utc)
    return EffectiveWindow(
        start=start, end=end, window_column=params["column"])
