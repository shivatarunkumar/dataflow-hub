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
"""load_pattern.type == "incremental": resume from the watermark persisted
by this job's last successful run. Shipped as "beta" for v1 -- watermark
races between concurrent runs and rollback-on-partial-failure are not yet
hardened (see dataflow/docs/config-reference.md).
"""

import datetime

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import (EffectiveWindow,
                                                    LoadPatternResolver,
                                                    WatermarkLookup)
from dataflow_framework.load_pattern.registry import register_load_pattern


@register_load_pattern("incremental")
class IncrementalLoadPatternResolver(LoadPatternResolver):

  def resolve(
      self,
      config: schema.Config,
      watermark_lookup: WatermarkLookup,
  ) -> EffectiveWindow:
    params = config.load_pattern.params
    watermark_column = params["watermark_column"]

    watermark_value = watermark_lookup()
    if watermark_value is None:
      initial = params.get("initial_watermark")
      if not initial:
        raise ValueError(
            f"load_pattern.incremental: no prior successful run found for "
            f"job {config.job.name!r} and no initial_watermark configured "
            f"-- set load_pattern.incremental.initial_watermark for the "
            f"first-ever run")
      watermark_value = datetime.datetime.fromisoformat(initial)
    if watermark_value.tzinfo is None:
      watermark_value = watermark_value.replace(tzinfo=datetime.timezone.utc)

    now = datetime.datetime.now(datetime.timezone.utc)
    return EffectiveWindow(
        start=watermark_value,
        end=now,
        window_column=watermark_column,
        watermark_column=watermark_column,
        watermark_value_used=watermark_value,
    )
