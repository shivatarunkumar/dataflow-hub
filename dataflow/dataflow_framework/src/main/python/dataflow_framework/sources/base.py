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
"""Base type for source connectors, registered via sources.registry."""

import abc

import apache_beam as beam

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import EffectiveWindow


class SourceConnector(abc.ABC):
  """One implementation per source.type, registered via
  sources.registry.register_source.
  """

  @abc.abstractmethod
  def read(
      self,
      pipeline: beam.Pipeline,
      config: schema.Config,
      effective_window: EffectiveWindow,
  ) -> beam.PCollection:
    """Reads this job's source into a PCollection of dict rows.

    Args:
      pipeline: the Beam pipeline being constructed.
      config: the fully merged job Config.
      effective_window: the resolved load_pattern window to apply.

    Returns:
      A PCollection of dict rows.
    """
    raise NotImplementedError

  @abc.abstractmethod
  def count_rows(
      self,
      config: schema.Config,
      effective_window: EffectiveWindow,
  ) -> int:
    """Independent row count for reconciliation (job_runs.source_row_count).

    Deliberately not derived from the pipeline's own read-stage metric --
    run directly against the source after the pipeline completes, so a bug
    in the read stage can't mask itself. See dataflow/docs/reconciliation.md.
    """
    raise NotImplementedError
