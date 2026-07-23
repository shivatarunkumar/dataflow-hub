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
"""source.type == "bigquery": table-mode (Storage Read API, with
row_restriction/selected_fields pushdown) or query-mode read.
"""

from typing import Optional

import apache_beam as beam
from google.cloud import bigquery as bq_client_lib

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import EffectiveWindow
from dataflow_framework.sources.base import SourceConnector
from dataflow_framework.sources.registry import register_source


@register_source("bigquery")
class BigQuerySource(SourceConnector):

  def read(
      self,
      pipeline: beam.Pipeline,
      config: schema.Config,
      effective_window: EffectiveWindow,
  ) -> beam.PCollection:
    bq = config.source.bigquery
    row_restriction = _build_row_restriction(bq.row_restriction,
                                              effective_window)

    if bq.mode == "table":
      return pipeline | "ReadBigQueryTable" >> beam.io.ReadFromBigQuery(
          table=bq.table_ref,
          method=beam.io.ReadFromBigQuery.Method.DIRECT_READ,
          row_restriction=row_restriction,
          selected_fields=bq.selected_fields or None,
      )

    query = bq.sql_query
    if row_restriction:
      query = f"SELECT * FROM ({query}) WHERE {row_restriction}"
    return pipeline | "ReadBigQueryQuery" >> beam.io.ReadFromBigQuery(
        query=query, use_standard_sql=True)

  def count_rows(
      self,
      config: schema.Config,
      effective_window: EffectiveWindow,
  ) -> int:
    bq = config.source.bigquery
    row_restriction = _build_row_restriction(bq.row_restriction,
                                              effective_window)
    if bq.mode == "table":
      base = f"SELECT COUNT(*) AS cnt FROM `{_to_standard_sql_ref(bq.table_ref)}`"
    else:
      base = f"SELECT COUNT(*) AS cnt FROM ({bq.sql_query})"
    query = f"{base} WHERE {row_restriction}" if row_restriction else base

    client = bq_client_lib.Client(project=config.run.project)
    rows = list(client.query(query).result())
    return int(rows[0]["cnt"])


def _build_row_restriction(
    static_restriction: Optional[str],
    window: EffectiveWindow,
) -> Optional[str]:
  clauses = []
  if static_restriction:
    clauses.append(f"({static_restriction})")
  if window.window_column and window.start is not None:
    clauses.append(f"{window.window_column} >= '{window.start.isoformat()}'")
  if window.window_column and window.end is not None:
    clauses.append(f"{window.window_column} < '{window.end.isoformat()}'")
  return " AND ".join(clauses) if clauses else None


def _to_standard_sql_ref(table_ref: str) -> str:
  """"project:dataset.table" -> "project.dataset.table" for use in
  standard SQL FROM clauses; passes "project.dataset.table" through
  unchanged.
  """
  return table_ref.replace(":", ".", 1)
