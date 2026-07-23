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
"""target.type == "bigquery": independent re-read row count via
SELECT COUNT(*).

v1 simplification: counts the whole target table, not just the rows this
run wrote. Correct for WRITE_TRUNCATE jobs and for the common "one job
owns this table" case; a table shared by multiple jobs/runs (WRITE_APPEND
with no run-tagging column) will over-count relative to this run alone --
scoping by a run-tagging column is a Phase 2 item.
"""

from google.cloud import bigquery

from dataflow_framework.config import schema
from dataflow_framework.reconciliation.base import TargetValidator
from dataflow_framework.reconciliation.registry import register_validator
from dataflow_framework.run_context import RunContext


@register_validator("bigquery")
class BigQueryTargetValidator(TargetValidator):

  def count_rows(self, config: schema.Config) -> int:
    bq = config.target.bigquery
    client = bigquery.Client(project=config.run.project)
    query = f"SELECT COUNT(*) AS cnt FROM `{_to_standard_sql_ref(bq.table_ref)}`"
    rows = list(client.query(query).result())
    return int(rows[0]["cnt"])

  def validate(
      self,
      config: schema.Config,
      run_context: RunContext,
      expected_row_count: int,
  ) -> dict:
    del config, run_context, expected_row_count  # no file-level checks for BQ
    return {}


def _to_standard_sql_ref(table_ref: str) -> str:
  return table_ref.replace(":", ".", 1)
