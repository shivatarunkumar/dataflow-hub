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
"""load_pattern.type == "full": no window filter, read everything."""

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import (EffectiveWindow,
                                                    LoadPatternResolver,
                                                    WatermarkLookup)
from dataflow_framework.load_pattern.registry import register_load_pattern


@register_load_pattern("full")
class FullLoadPatternResolver(LoadPatternResolver):

  def resolve(
      self,
      config: schema.Config,
      watermark_lookup: WatermarkLookup,
  ) -> EffectiveWindow:
    del config, watermark_lookup  # unused
    return EffectiveWindow()
