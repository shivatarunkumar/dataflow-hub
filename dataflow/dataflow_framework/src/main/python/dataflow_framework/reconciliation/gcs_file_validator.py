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
"""target.type == "gcs": independent re-read row count, plus GCS-specific
file validation (existence, stray/unexpected files, empty files, trailer
self-consistency).
"""

import jinja2
import pyarrow.parquet as pq
from apache_beam.io.filesystems import FileSystems

from dataflow_framework.config import schema
from dataflow_framework.reconciliation.base import TargetValidator
from dataflow_framework.reconciliation.registry import register_validator
from dataflow_framework.run_context import RunContext
from dataflow_framework.targets import gcs as gcs_target


@register_validator("gcs")
class GcsTargetValidator(TargetValidator):

  def count_rows(self, config: schema.Config) -> int:
    gcs = config.target.gcs
    files = _list_data_files(gcs)
    header_line_count = _same_file_header_line_count(gcs)

    if gcs.format == "parquet":
      return sum(
          pq.ParquetFile(FileSystems.open(p)).metadata.num_rows
          for p in files)

    total = 0
    for path in files:
      with FileSystems.open(path) as f:
        line_count = sum(1 for _ in f)
      total += max(line_count - header_line_count, 0)
    return total

  def validate(
      self,
      config: schema.Config,
      run_context: RunContext,
      expected_row_count: int,
  ) -> dict:
    gcs = config.target.gcs
    template_vars = run_context.template_vars()

    data_files = _list_data_files(gcs)
    detail = {
        "files_found": len(data_files),
        "existence_check": (
            "PASS" if data_files or expected_row_count == 0 else "FAIL"),
        "unexpected_files": _find_unexpected_files(gcs),
        "empty_files": [p for p in data_files if _line_count(p) == 0],
    }

    if gcs.trailer.enabled:
      detail["trailer_self_consistency"] = _check_trailer(
          gcs, template_vars, expected_row_count)

    return detail


def _list_data_files(gcs: schema.GcsTargetConfig) -> list[str]:
  suffix = gcs_target.FORMAT_SUFFIX[gcs.format]
  pattern = f"{gcs.output_path.rstrip('/')}/{gcs.naming.file_prefix}*{suffix}"
  match = FileSystems.match([pattern])
  paths = [m.path for m in match[0].metadata_list]
  return [p for p in paths if not _is_header_or_trailer_file(p, gcs)]


def _find_unexpected_files(gcs: schema.GcsTargetConfig) -> list[str]:
  """Files directly under output_path that don't match this run's naming
  convention -- e.g. left behind by a run with a different file_prefix or
  a config typo. Excludes the quarantine subdirectory, which is expected
  to contain differently-named files by design.
  """
  pattern = f"{gcs.output_path.rstrip('/')}/*"
  match = FileSystems.match([pattern])
  all_paths = [m.path for m in match[0].metadata_list]
  expected_prefix = f"{gcs.output_path.rstrip('/')}/{gcs.naming.file_prefix}"
  return [
      p for p in all_paths
      if not p.startswith(expected_prefix) and
      f"/{gcs_target.QUARANTINE_DIR}/" not in p
  ]


def _is_header_or_trailer_file(path: str, gcs: schema.GcsTargetConfig) -> bool:
  if (gcs.header.enabled and gcs.header.placement == "separate_file" and
      gcs.header.separate_file_suffix in path):
    return True
  if (gcs.trailer.enabled and gcs.trailer.placement == "separate_file" and
      gcs.trailer.separate_file_suffix in path):
    return True
  return False


def _same_file_header_line_count(gcs: schema.GcsTargetConfig) -> int:
  if not (gcs.header.enabled and gcs.header.placement == "same_file"):
    return 0
  # Mirrors targets.gcs.render_header's line count -- an empty
  # template_vars is fine here since only custom_lines' literal text
  # length matters for the line count, not the rendered values.
  header_text = gcs_target.render_header(gcs, {})
  return header_text.count("\n") + 1 if header_text else 0


def _line_count(path: str) -> int:
  with FileSystems.open(path) as f:
    return sum(1 for _ in f)


def _check_trailer(
    gcs: schema.GcsTargetConfig,
    template_vars: dict,
    expected_row_count: int,
) -> str:
  merged = dict(template_vars)
  merged["record_count"] = expected_row_count
  expected_line = jinja2.Template(gcs.trailer.template).render(**merged)

  main_prefix = f"{gcs.output_path.rstrip('/')}/{gcs.naming.file_prefix}"
  if gcs.trailer.placement == "separate_file":
    trailer_path = (
        f"{main_prefix}{gcs.trailer.separate_file_suffix}"
        f"{gcs_target.FORMAT_SUFFIX['csv']}")
    with FileSystems.open(trailer_path) as f:
      actual = f.read().decode("utf-8").strip()
  else:
    main_path = f"{main_prefix}{gcs_target.FORMAT_SUFFIX['csv']}"
    with FileSystems.open(main_path) as f:
      lines = f.read().decode("utf-8").splitlines()
    actual = lines[-1] if lines else ""

  return "PASS" if actual == expected_line else "FAIL"
