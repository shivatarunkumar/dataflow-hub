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
"""target.type == "gcs": CSV or Parquet write, with customizable
header/trailer for CSV.

v1 simplifications, documented rather than hidden:
  * naming.shard_template is accepted in config but v1 always uses Beam's
    default shard naming ("-SSSSS-of-NNNNN") except when a same_file
    trailer forces a single shard (see below) -- a full template-string
    parser is deferred.
  * header/trailer only apply to format="csv"; they're a no-op for
    "parquet" (parquet is self-describing via its embedded schema).
  * A same_file trailer needs the final row count, which isn't known
    until after the Beam pipeline finishes, so it forces num_shards=1 for
    the main write and is appended to that single file by the caller
    (orchestrator) post-run -- see PendingTrailer / finalize_trailer().
"""

import csv
import io

import apache_beam as beam
import jinja2
from apache_beam.io.filesystems import FileSystems

from dataflow_framework.config import schema
from dataflow_framework.run_context import RunContext
from dataflow_framework.targets.base import (PendingTrailer, TargetWriter,
                                              WriteResult)
from dataflow_framework.targets.registry import register_target

FORMAT_SUFFIX = {"csv": ".csv", "parquet": ".parquet"}
QUARANTINE_DIR = "_quarantine"


@register_target("gcs")
class GcsTarget(TargetWriter):

  def write(
      self,
      main_rows: beam.PCollection,
      quarantine_rows: beam.PCollection,
      config: schema.Config,
      run_context: RunContext,
  ) -> WriteResult:
    gcs = config.target.gcs
    template_vars = run_context.template_vars()

    same_file_trailer = gcs.trailer.enabled and gcs.trailer.placement == "same_file"
    header_text = (
        render_header(gcs, template_vars) if gcs.header.enabled else None)
    inline_header = (
        header_text if gcs.header.enabled and
        gcs.header.placement == "same_file" else None)

    main_prefix = f"{gcs.output_path.rstrip('/')}/{gcs.naming.file_prefix}"
    _write_shards(
        main_rows,
        gcs,
        file_path_prefix=main_prefix,
        header=inline_header,
        num_shards=1 if same_file_trailer else None,
        label="WriteMainRows",
    )

    quarantine_prefix = (
        f"{gcs.output_path.rstrip('/')}/{QUARANTINE_DIR}/"
        f"{gcs.naming.file_prefix}")
    _write_shards(
        quarantine_rows,
        gcs,
        file_path_prefix=quarantine_prefix,
        header=inline_header,
        num_shards=None,
        label="WriteQuarantineRows",
    )

    if gcs.header.enabled and gcs.header.placement == "separate_file":
      _write_static_file(
          main_rows.pipeline,
          content=header_text,
          file_path_prefix=f"{main_prefix}{gcs.header.separate_file_suffix}",
          suffix=FORMAT_SUFFIX["csv"],
          label="WriteSeparateHeader",
      )

    pending_trailer = None
    if gcs.trailer.enabled and gcs.format == "csv":
      if gcs.trailer.placement == "separate_file":
        _write_trailer_separate_file(main_rows, gcs, main_prefix,
                                      template_vars)
      else:
        pending_trailer = PendingTrailer(
            output_file_path=f"{main_prefix}{FORMAT_SUFFIX['csv']}",
            template=gcs.trailer.template,
        )

    return WriteResult(pending_trailer=pending_trailer)


def finalize_trailer(pending: PendingTrailer, template_vars: dict) -> None:
  """Appends a same_file trailer to the single output shard produced when
  GcsTarget.write() forced num_shards=1. Called by the orchestrator after
  the Beam pipeline completes and the final row count is known.
  """
  line = jinja2.Template(pending.template).render(**template_vars) + "\n"
  with FileSystems.open(pending.output_file_path) as f:
    existing = f.read()
  with FileSystems.create(pending.output_file_path) as f:
    f.write(existing)
    f.write(line.encode("utf-8"))


def render_header(gcs: schema.GcsTargetConfig, template_vars: dict) -> str:
  lines = []
  if gcs.header.include_column_names and gcs.schema.explicit_schema:
    columns = [f["name"] for f in gcs.schema.explicit_schema]
    lines.append(gcs.csv.delimiter.join(columns))
  for raw_line in gcs.header.custom_lines:
    lines.append(jinja2.Template(raw_line).render(**template_vars))
  return "\n".join(lines)


def _write_shards(
    rows: beam.PCollection,
    gcs: schema.GcsTargetConfig,
    file_path_prefix: str,
    header,
    num_shards,
    label: str,
) -> None:
  if gcs.format == "csv":
    lines = rows | f"{label}ToCsvLine" >> beam.Map(
        _row_to_csv_line, delimiter=gcs.csv.delimiter)
    write_kwargs = {"header": header} if header else {}
    if num_shards is not None:
      write_kwargs["num_shards"] = num_shards
      write_kwargs["shard_name_template"] = ""
    lines | label >> beam.io.WriteToText(
        file_path_prefix,
        file_name_suffix=FORMAT_SUFFIX["csv"],
        **write_kwargs,
    )
  elif gcs.format == "parquet":
    schema_fields = gcs.schema.explicit_schema
    if not schema_fields:
      raise ValueError(
          "target.gcs.format 'parquet' requires target.gcs.schema."
          "explicit_schema to build a pyarrow schema")
    import pyarrow  # pylint: disable=import-outside-toplevel
    pa_schema = pyarrow.schema([(f["name"], pyarrow.string())
                                 for f in schema_fields])
    write_kwargs = {"num_shards": num_shards} if num_shards else {}
    rows | label >> beam.io.WriteToParquet(
        file_path_prefix, schema=pa_schema, **write_kwargs)
  else:
    raise ValueError(f"Unsupported target.gcs.format: {gcs.format!r}")


def _write_trailer_separate_file(
    main_rows: beam.PCollection,
    gcs: schema.GcsTargetConfig,
    main_prefix: str,
    template_vars: dict,
) -> None:
  trailer_prefix = f"{main_prefix}{gcs.trailer.separate_file_suffix}"
  (
      main_rows
      | "CountForTrailer" >> beam.combiners.Count.Globally()
      | "RenderTrailer" >> beam.Map(
          _render_trailer,
          template=gcs.trailer.template,
          template_vars=template_vars)
      | "WriteTrailerFile" >> beam.io.WriteToText(
          trailer_prefix,
          file_name_suffix=FORMAT_SUFFIX["csv"],
          num_shards=1,
          shard_name_template="",
      ))


def _render_trailer(record_count: int, template: str, template_vars: dict) -> str:
  merged = dict(template_vars)
  merged["record_count"] = record_count
  return jinja2.Template(template).render(**merged)


def _write_static_file(
    pipeline: beam.Pipeline,
    content: str,
    file_path_prefix: str,
    suffix: str,
    label: str,
) -> None:
  (
      pipeline
      | f"{label}Create" >> beam.Create([content])
      | label >> beam.io.WriteToText(
          file_path_prefix,
          file_name_suffix=suffix,
          num_shards=1,
          shard_name_template="",
      ))


def _row_to_csv_line(row: dict, delimiter: str) -> str:
  buf = io.StringIO()
  writer = csv.writer(buf, delimiter=delimiter, lineterminator="")
  writer.writerow(list(row.values()))
  return buf.getvalue()
