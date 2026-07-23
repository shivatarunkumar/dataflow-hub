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
"""Per-run identity/timing, threaded through target writers (for header/
trailer templating) and the tracking writers (for job_runs). Constructed
once by entrypoint.run_pipeline() at the start of a run.
"""

import dataclasses
import datetime

from dataflow_framework.load_pattern.base import EffectiveWindow


@dataclasses.dataclass
class RunContext:
  run_id: str
  job_name: str
  effective_window: EffectiveWindow
  start_ts: datetime.datetime

  def template_vars(self) -> dict[str, str]:
    """Placeholders available to target.gcs.header.custom_lines and
    target.gcs.trailer.template.
    """
    return {
        "job_name": self.job_name,
        "run_id": self.run_id,
        "extract_window_start": _iso_or_empty(self.effective_window.start),
        "extract_window_end": _iso_or_empty(self.effective_window.end),
        "run_date": self.start_ts.date().isoformat(),
    }


def _iso_or_empty(value) -> str:
  return value.isoformat() if value is not None else ""
