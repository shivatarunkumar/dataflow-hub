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
"""Base type for target connectors, registered via targets.registry."""

import abc
import dataclasses
from typing import Optional

import apache_beam as beam

from dataflow_framework.config import schema
from dataflow_framework.run_context import RunContext


@dataclasses.dataclass
class PendingTrailer:
  """A same_file trailer can't be computed until the row count is known,
  which isn't until after the Beam pipeline finishes -- so writers that
  need one return this, and the orchestrator appends it post-run.
  """
  output_file_path: str
  template: str


@dataclasses.dataclass
class WriteResult:
  pending_trailer: Optional[PendingTrailer] = None


class TargetWriter(abc.ABC):
  """One implementation per target.type, registered via
  targets.registry.register_target.
  """

  @abc.abstractmethod
  def write(
      self,
      main_rows: beam.PCollection,
      quarantine_rows: beam.PCollection,
      config: schema.Config,
      run_context: RunContext,
  ) -> WriteResult:
    """Writes rows to this job's target.

    Args:
      main_rows: PASS + WARN rows (see controls.router) -- the "real"
        output.
      quarantine_rows: QUARANTINE + FAIL rows -- routed to a
        format-appropriate quarantine sink instead of the main target.
      config: the fully merged job Config.
      run_context: this run's identity/timing, for header/trailer
        templating.

    Returns:
      A WriteResult describing any post-pipeline finalization still
      needed (e.g. a same_file trailer append).
    """
    raise NotImplementedError
