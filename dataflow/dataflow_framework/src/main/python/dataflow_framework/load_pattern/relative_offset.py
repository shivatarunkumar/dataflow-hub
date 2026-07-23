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
"""load_pattern.type == "relative_offset": generalized T-N. offset_days=1 is
T-1, offset_days=2 is T-2, etc. -- one resolver parameterized by an integer,
not one class per offset.
"""

import datetime

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import (EffectiveWindow,
                                                    LoadPatternResolver,
                                                    WatermarkLookup)
from dataflow_framework.load_pattern.registry import register_load_pattern


@register_load_pattern("relative_offset")
class RelativeOffsetLoadPatternResolver(LoadPatternResolver):

  def resolve(
      self,
      config: schema.Config,
      watermark_lookup: WatermarkLookup,
  ) -> EffectiveWindow:
    del watermark_lookup  # unused
    params = config.load_pattern.params
    offset_days = int(params["offset_days"])
    today = datetime.datetime.now(datetime.timezone.utc).date()
    target_date = today - datetime.timedelta(days=offset_days)
    start = datetime.datetime.combine(
        target_date, datetime.time.min, tzinfo=datetime.timezone.utc)
    end = start + datetime.timedelta(days=1)
    return EffectiveWindow(
        start=start, end=end, window_column=params["column"])
