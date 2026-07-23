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
"""source.type == "gcs": file-pattern read of CSV or Parquet files.

A window filter (from load_pattern) is applied as a post-read beam.Filter
rather than pushed down, since GCS has no native predicate pushdown the way
BigQuery's Storage Read API does.
"""

import datetime
from typing import Optional

import apache_beam as beam
import pyarrow.parquet as pq
from apache_beam.io.filesystems import FileSystems

from dataflow_framework.config import schema
from dataflow_framework.load_pattern.base import EffectiveWindow
from dataflow_framework.sources.base import SourceConnector
from dataflow_framework.sources.registry import register_source


@register_source("gcs")
class GcsSource(SourceConnector):

  def read(
      self,
      pipeline: beam.Pipeline,
      config: schema.Config,
      effective_window: EffectiveWindow,
  ) -> beam.PCollection:
    gcs = config.source.gcs

    if gcs.format == "csv":
      columns = [f["name"] for f in gcs.schema.explicit_schema]
      rows = (
          pipeline
          | "ReadGcsCsv" >> beam.io.ReadFromText(
              gcs.input_path,
              skip_header_lines=1 if gcs.csv.has_header else 0)
          | "ParseCsv" >> beam.Map(
              _parse_csv_line, delimiter=gcs.csv.delimiter, columns=columns))
    elif gcs.format == "parquet":
      rows = pipeline | "ReadGcsParquet" >> beam.io.ReadFromParquet(
          gcs.input_path)
    else:
      raise ValueError(f"Unsupported source.gcs.format: {gcs.format!r}")

    if effective_window.window_column:
      rows = rows | "FilterWindow" >> beam.Filter(
          _in_window,
          column=effective_window.window_column,
          start=effective_window.start,
          end=effective_window.end,
      )
    return rows

  def count_rows(
      self,
      config: schema.Config,
      effective_window: EffectiveWindow,
  ) -> int:
    gcs = config.source.gcs
    match_results = FileSystems.match([gcs.input_path])
    file_metadata = match_results[0].metadata_list

    if gcs.format == "parquet":
      total = sum(
          pq.ParquetFile(FileSystems.open(m.path)).metadata.num_rows
          for m in file_metadata)
    else:
      total = 0
      for m in file_metadata:
        with FileSystems.open(m.path) as f:
          line_count = sum(1 for _ in f)
        total += line_count - (1 if gcs.csv.has_header else 0)

    if not effective_window.window_column:
      return total

    # A window filter is applied in-pipeline (see read()), so the
    # independent count must apply the same filter to stay comparable --
    # re-read and filter rather than trust the unfiltered file total.
    filtered = 0
    columns = [f["name"] for f in gcs.schema.explicit_schema]
    for m in file_metadata:
      if gcs.format == "parquet":
        table = pq.read_table(FileSystems.open(m.path))
        for row in table.to_pylist():
          if _in_window(row, effective_window.window_column,
                        effective_window.start, effective_window.end):
            filtered += 1
      else:
        with FileSystems.open(m.path) as f:
          lines = f.read().decode("utf-8").splitlines()
        if gcs.csv.has_header:
          lines = lines[1:]
        for line in lines:
          row = _parse_csv_line(line, gcs.csv.delimiter, columns)
          if _in_window(row, effective_window.window_column,
                        effective_window.start, effective_window.end):
            filtered += 1
    return filtered


def _parse_csv_line(line: str, delimiter: str, columns: list[str]) -> dict:
  values = line.split(delimiter)
  return dict(zip(columns, values))


def _in_window(
    row: dict,
    column: str,
    start: Optional[datetime.datetime],
    end: Optional[datetime.datetime],
) -> bool:
  raw = row.get(column)
  if raw is None:
    return False
  value = raw if isinstance(raw, datetime.datetime) else (
      datetime.datetime.fromisoformat(str(raw)))
  if value.tzinfo is None:
    value = value.replace(tzinfo=datetime.timezone.utc)
  if start is not None and value < start:
    return False
  if end is not None and value >= end:
    return False
  return True
