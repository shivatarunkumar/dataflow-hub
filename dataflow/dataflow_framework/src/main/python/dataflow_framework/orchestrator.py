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
"""Wires source -> transform -> controls -> target into a single Beam
pipeline, generically over the registries -- this is the one place that
knows the shape of the pipeline, and it never references a specific
connector/rule/transform by name.
"""

import dataclasses

import apache_beam as beam
from apache_beam.metrics import Metrics
from apache_beam.options.pipeline_options import PipelineOptions

from dataflow_framework.config import schema
from dataflow_framework.controls import router
from dataflow_framework.controls.registry import RULE_REGISTRY  # noqa: F401  (forces registration)
from dataflow_framework.run_context import RunContext
from dataflow_framework.sources.registry import get_connector
from dataflow_framework.targets.base import WriteResult
from dataflow_framework.targets.registry import get_writer
from dataflow_framework.transforms.registry import get_transform

METRICS_NAMESPACE = "pipeline"


@dataclasses.dataclass
class BuiltPipeline:
  pipeline: beam.Pipeline
  write_result: WriteResult


class _CountingDoFn(beam.DoFn):
  """Increments a Beam counter per row it passes through unchanged -- how
  job_runs.rows_read/rows_written (the pipeline's own metrics) are
  populated, kept deliberately separate from the independent reconciliation
  counts computed after the run (see reconciliation/base.py).
  """

  def __init__(self, counter_name: str):
    self._counter_name = counter_name

  def setup(self):
    self._counter = Metrics.counter(METRICS_NAMESPACE, self._counter_name)

  def process(self, row):
    self._counter.inc()
    yield row


def build_pipeline(
    config: schema.Config,
    pipeline_options: PipelineOptions,
    run_context: RunContext,
) -> BuiltPipeline:
  pipeline = beam.Pipeline(options=pipeline_options)

  source = get_connector(config.source.type)
  rows = source.read(pipeline, config, run_context.effective_window)
  rows = rows | "CountRowsRead" >> beam.ParDo(_CountingDoFn("rows_read"))

  for i, transformation in enumerate(config.transformations):
    transform = get_transform(transformation.type)
    rows = rows | f"Transform{i}_{transformation.type}" >> beam.Map(
        transform.apply, transformation=transformation)

  tagged = router.apply_controls(rows, config)
  main_rows = (
      tagged[router.PASS_TAG], tagged[router.WARN_TAG]
  ) | "FlattenMainRows" >> beam.Flatten()
  quarantine_rows = (
      tagged[router.QUARANTINE_TAG], tagged[router.FAIL_TAG]
  ) | "FlattenQuarantineRows" >> beam.Flatten()

  main_rows = main_rows | "CountRowsWritten" >> beam.ParDo(
      _CountingDoFn("rows_written"))

  writer = get_writer(config.target.type)
  write_result = writer.write(main_rows, quarantine_rows, config, run_context)

  return BuiltPipeline(pipeline=pipeline, write_result=write_result)
