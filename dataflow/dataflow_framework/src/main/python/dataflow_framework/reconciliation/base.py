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
"""Base type for target-side reconciliation, registered via
reconciliation.registry. Run by the launcher after the Beam pipeline
completes, not inside workers -- both the count and the file-validation
detail need the finished output, not a mid-pipeline snapshot.
"""

import abc

from dataflow_framework.config import schema
from dataflow_framework.run_context import RunContext


class TargetValidator(abc.ABC):
  """One implementation per target.type, registered via
  reconciliation.registry.register_validator.
  """

  @abc.abstractmethod
  def count_rows(self, config: schema.Config) -> int:
    """Independent row count for reconciliation (job_runs.target_row_count).

    A genuine re-read of the target, not the pipeline's own write-stage
    metric -- see dataflow/docs/reconciliation.md.
    """
    raise NotImplementedError

  @abc.abstractmethod
  def validate(
      self,
      config: schema.Config,
      run_context: RunContext,
      expected_row_count: int,
  ) -> dict:
    """Target-type-specific checks beyond row counts (e.g. GCS file
    existence/naming/trailer self-consistency/empty-file). Returns a
    JSON-able dict stored in job_runs.reconciliation_details.

    Args:
      config: the fully merged job Config.
      run_context: this run's identity/timing.
      expected_row_count: the count from count_rows(), used e.g. for
        trailer self-consistency checks.
    """
    raise NotImplementedError
