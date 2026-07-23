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
"""Base types for load-pattern resolution: turning a job's declared
``load_pattern`` config into a concrete window/filter a source connector can
apply. See dataflow/docs/config-reference.md for the load_pattern types.
"""

import abc
import dataclasses
import datetime
from typing import Callable, Optional

from dataflow_framework.config import schema

# Returns the watermark value persisted by the last successful run of this
# job (job_runs.watermark_value_new), or None if there hasn't been one yet.
# Bound/curried by the caller (orchestrator/entrypoint) so load_pattern
# resolvers don't need to know how to talk to BigQuery themselves.
WatermarkLookup = Callable[[], Optional[datetime.datetime]]


@dataclasses.dataclass
class EffectiveWindow:
  """The concrete, resolved outcome of a load_pattern -- what a source
  connector actually applies, and what gets recorded in
  job_runs.extract_window_start/end.
  """
  start: Optional[datetime.datetime] = None
  end: Optional[datetime.datetime] = None
  # Column the [start, end) window applies to. Source-agnostic by design:
  # the BigQuery source pushes it down as an additional row_restriction
  # predicate; the GCS source applies it as a post-read beam.Filter. None
  # means "no window filter" (the "full" load pattern).
  window_column: Optional[str] = None
  watermark_column: Optional[str] = None
  watermark_value_used: Optional[datetime.datetime] = None


class LoadPatternResolver(abc.ABC):
  """One implementation per load_pattern.type, registered via
  load_pattern.registry.register_load_pattern.
  """

  @abc.abstractmethod
  def resolve(
      self,
      config: schema.Config,
      watermark_lookup: WatermarkLookup,
  ) -> EffectiveWindow:
    """Resolves this job's load_pattern config into a concrete window.

    Args:
      config: the fully merged job Config.
      watermark_lookup: callable returning the last successful run's
        persisted watermark, or None. Only used by the "incremental"
        resolver.

    Returns:
      The EffectiveWindow to apply to the source read.
    """
    raise NotImplementedError
