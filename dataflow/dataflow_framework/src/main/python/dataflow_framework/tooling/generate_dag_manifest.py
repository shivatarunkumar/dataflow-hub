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
"""Scans every job config in an environment and writes one small
dag_manifest.yaml -- the only file Airflow's DAG factory
(dataflow/airflow_dags/dataflow_job_dag_factory.py) actually reads at
DAG-parse time, since Airflow re-parses DAG files every ~30s and can't
afford to load dozens of full job configs on every cycle. Run as a CI step
whenever configs change; see dataflow/docs/airflow-orchestration.md.

Usage:
  python -m dataflow_framework.tooling.generate_dag_manifest \\
      --env_dir=dataflow/configs/int
"""

import argparse
import glob
import logging
import sys
from typing import Optional

import yaml
from apache_beam.io.filesystems import FileSystems

from dataflow_framework.config import loader as config_loader

_LOGGER = logging.getLogger(__name__)


def generate_manifest(env_dir: str) -> dict:
  env_name = env_dir.rstrip("/").split("/")[-1]
  job_paths = sorted(glob.glob(f"{env_dir}/*_jobs/*.yaml"))

  jobs = []
  for job_path in job_paths:
    entry = _build_entry(job_path)
    if entry is not None:
      jobs.append(entry)
  return {"environment": env_name, "jobs": jobs}


def _build_entry(job_path: str) -> Optional[dict]:
  try:
    config = config_loader.load_config(job_path)
  except Exception as e:  # pylint: disable=broad-except
    # Placeholder/incomplete job configs (e.g. Phase 2 JDBC jobs not yet
    # filled in) shouldn't break manifest generation for every other job.
    _LOGGER.warning("Skipping %s: failed to load (%s)", job_path, e)
    return None

  airflow = config.orchestration.airflow
  if airflow is None:
    _LOGGER.info("Skipping %s: no orchestration.airflow block", job_path)
    return None

  notify = None
  if airflow.notify_on_failure:
    notify = {
        "channel": airflow.notify_on_failure.channel,
        "target": airflow.notify_on_failure.target,
    }

  return {
      "job_name": config.job.name,
      "dag_id": airflow.dag_id or config.job.name,
      "config_path": job_path,
      "schedule_interval": airflow.schedule_interval,
      "start_date": airflow.start_date,
      "retries": airflow.retries,
      "retry_delay_minutes": airflow.retry_delay_minutes,
      "sla_minutes": airflow.sla_minutes,
      "depends_on": airflow.depends_on,
      "tags": airflow.tags,
      "notify_on_failure": notify,
      # check_run_status needs to know where THIS job's own tracking
      # tables live -- per-team, not centralized (see config-reference.md).
      "tracking_project": config.tracking.project or config.run.project,
      "tracking_dataset": config.tracking.dataset,
      "audit_table": config.tracking.audit_table,
  }


def write_manifest(env_dir: str) -> str:
  manifest = generate_manifest(env_dir)
  output_path = f"{env_dir.rstrip('/')}/dag_manifest.yaml"
  content = yaml.safe_dump(manifest, sort_keys=False)
  with FileSystems.create(output_path) as f:
    f.write(content.encode("utf-8"))
  return output_path


def main(raw_args: Optional[list[str]] = None) -> None:
  logging.getLogger().setLevel(logging.INFO)
  raw_args = raw_args if raw_args is not None else sys.argv[1:]

  parser = argparse.ArgumentParser()
  parser.add_argument(
      "--env_dir",
      required=True,
      help="e.g. dataflow/configs/int")
  args = parser.parse_args(raw_args)

  output_path = write_manifest(args.env_dir)
  _LOGGER.info("Wrote %s", output_path)


if __name__ == "__main__":
  main()
