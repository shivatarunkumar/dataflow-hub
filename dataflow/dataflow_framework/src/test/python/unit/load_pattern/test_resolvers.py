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
"""Unit tests for load_pattern/{full,date_range,relative_offset,monthly,
incremental}.py.
"""

import datetime

import pytest

from dataflow_framework.config.schema import (Config, JobInfo,
                                                LoadPatternConfig, RunConfig,
                                                SourceConfig, TargetConfig,
                                                TrackingConfig)
from dataflow_framework.load_pattern.date_range import \
    DateRangeLoadPatternResolver
from dataflow_framework.load_pattern.full import FullLoadPatternResolver
from dataflow_framework.load_pattern.incremental import \
    IncrementalLoadPatternResolver
from dataflow_framework.load_pattern.monthly import MonthlyLoadPatternResolver
from dataflow_framework.load_pattern.relative_offset import \
    RelativeOffsetLoadPatternResolver


def _config(load_pattern_type, params):
  return Config(
      version=1,
      job=JobInfo(name="test"),
      run=RunConfig(project="p"),
      tracking=TrackingConfig(dataset="d"),
      source=SourceConfig(type="bigquery"),
      target=TargetConfig(type="gcs"),
      load_pattern=LoadPatternConfig(type=load_pattern_type, params=params),
  )


def test_full_has_no_window():
  window = FullLoadPatternResolver().resolve(
      _config("full", {}), lambda: None)
  assert window.start is None
  assert window.end is None
  assert window.window_column is None


def test_date_range_end_is_exclusive_day_after_end_date():
  config = _config(
      "date_range", {
          "column": "order_ts",
          "start_date": "2026-06-01",
          "end_date": "2026-06-30",
      })
  window = DateRangeLoadPatternResolver().resolve(config, lambda: None)

  assert window.window_column == "order_ts"
  assert window.start == datetime.datetime(
      2026, 6, 1, tzinfo=datetime.timezone.utc)
  assert window.end == datetime.datetime(
      2026, 7, 1, tzinfo=datetime.timezone.utc)


def test_relative_offset_one_is_yesterday():
  config = _config("relative_offset", {"column": "ts", "offset_days": 1})
  window = RelativeOffsetLoadPatternResolver().resolve(config, lambda: None)

  today = datetime.datetime.now(datetime.timezone.utc).date()
  expected_start = today - datetime.timedelta(days=1)
  assert window.start.date() == expected_start
  assert (window.end - window.start) == datetime.timedelta(days=1)


def test_monthly_previous_is_last_calendar_month():
  config = _config("monthly", {"column": "ts", "month": "previous"})
  window = MonthlyLoadPatternResolver().resolve(config, lambda: None)

  assert window.start.day == 1
  assert window.end.day == 1
  assert window.start < window.end
  assert (window.end - window.start).days in (28, 29, 30, 31)


def test_monthly_explicit_month():
  config = _config("monthly", {"column": "ts", "month": "2026-02"})
  window = MonthlyLoadPatternResolver().resolve(config, lambda: None)

  assert window.start == datetime.datetime(
      2026, 2, 1, tzinfo=datetime.timezone.utc)
  assert window.end == datetime.datetime(
      2026, 3, 1, tzinfo=datetime.timezone.utc)


def test_incremental_uses_prior_watermark():
  config = _config("incremental", {"watermark_column": "ts"})
  prior = datetime.datetime(2026, 5, 1, tzinfo=datetime.timezone.utc)
  window = IncrementalLoadPatternResolver().resolve(config, lambda: prior)

  assert window.start == prior
  assert window.watermark_column == "ts"
  assert window.watermark_value_used == prior


def test_incremental_falls_back_to_initial_watermark_on_first_run():
  config = _config(
      "incremental",
      {
          "watermark_column": "ts",
          "initial_watermark": "2020-01-01T00:00:00",
      },
  )
  window = IncrementalLoadPatternResolver().resolve(config, lambda: None)

  assert window.start == datetime.datetime(
      2020, 1, 1, tzinfo=datetime.timezone.utc)


def test_incremental_raises_without_prior_run_or_initial_watermark():
  config = _config("incremental", {"watermark_column": "ts"})

  with pytest.raises(ValueError):
    IncrementalLoadPatternResolver().resolve(config, lambda: None)
