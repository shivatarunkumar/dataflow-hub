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
"""target.type == "bigquery": table write with configurable write/create
disposition. Quarantined rows go to a sibling "<table>_quarantine" table
(same dataset), auto-created, so bad rows are inspectable without ever
landing in the real table.
"""

import apache_beam as beam
from apache_beam.io.gcp.bigquery import SCHEMA_AUTODETECT

from dataflow_framework.config import schema
from dataflow_framework.run_context import RunContext
from dataflow_framework.targets.base import TargetWriter, WriteResult
from dataflow_framework.targets.registry import register_target


@register_target("bigquery")
class BigQueryTarget(TargetWriter):

  def write(
      self,
      main_rows: beam.PCollection,
      quarantine_rows: beam.PCollection,
      config: schema.Config,
      run_context: RunContext,
  ) -> WriteResult:
    del run_context  # unused -- BigQuery targets have no header/trailer
    bq = config.target.bigquery
    schema_arg = _build_schema_arg(bq.schema)
    write_disposition = getattr(beam.io.BigQueryDisposition,
                                 bq.write_disposition)
    create_disposition = getattr(beam.io.BigQueryDisposition,
                                  bq.create_disposition)

    main_rows | "WriteMainToBigQuery" >> beam.io.WriteToBigQuery(
        table=bq.table_ref,
        schema=schema_arg,
        write_disposition=write_disposition,
        create_disposition=create_disposition,
        method=beam.io.WriteToBigQuery.Method.FILE_LOADS,
    )

    quarantine_rows | "WriteQuarantineToBigQuery" >> beam.io.WriteToBigQuery(
        table=_quarantine_table_ref(bq.table_ref),
        schema=schema_arg,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
        create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        method=beam.io.WriteToBigQuery.Method.FILE_LOADS,
    )

    return WriteResult()


def _build_schema_arg(target_schema: schema.TargetSchemaConfig):
  if target_schema.source == "explicit" and target_schema.explicit_schema:
    return {
        "fields": [{
            "name": f["name"],
            "type": f["type"],
            "mode": f.get("mode", "NULLABLE"),
        } for f in target_schema.explicit_schema]
    }
  return SCHEMA_AUTODETECT


def _quarantine_table_ref(table_ref: str) -> str:
  """"project:dataset.table" -> "project:dataset.table_quarantine"."""
  return f"{table_ref}_quarantine"
