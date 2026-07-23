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
"""Shared source/target descriptor building, used by both
metadata_writer.py (job_metadata.source_descriptor) and audit_writer.py
(job_runs.source_descriptor) so the JSON shape stays identical between the
"declared" and "actually used" copies.
"""

import dataclasses

from dataflow_framework.config import schema


def source_descriptor(source: schema.SourceConfig) -> dict:
  if source.type == "bigquery" and source.bigquery:
    return dataclasses.asdict(source.bigquery)
  if source.type == "gcs" and source.gcs:
    return dataclasses.asdict(source.gcs)
  return {}


def target_descriptor(target: schema.TargetConfig) -> dict:
  if target.type == "gcs" and target.gcs:
    return dataclasses.asdict(target.gcs)
  if target.type == "bigquery" and target.bigquery:
    return dataclasses.asdict(target.bigquery)
  return {}
