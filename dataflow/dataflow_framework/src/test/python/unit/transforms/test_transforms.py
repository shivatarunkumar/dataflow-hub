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
"""Unit tests for transforms/{rename,cast,derive}.py."""

import datetime

from dataflow_framework.config.schema import TransformationConfig
from dataflow_framework.transforms.cast import CastTransform
from dataflow_framework.transforms.derive import DeriveTransform
from dataflow_framework.transforms.rename import RenameTransform


def test_rename_moves_value_to_new_key():
  transform = RenameTransform()
  row = {"customer_id": "C1", "amount": "10"}
  config = TransformationConfig(
      type="rename", column="customer_id", params={"to": "cust_id"})

  result = transform.apply(row, config)

  assert result == {"cust_id": "C1", "amount": "10"}
  assert row == {"customer_id": "C1", "amount": "10"}  # not mutated


def test_rename_missing_column_is_a_noop():
  transform = RenameTransform()
  row = {"amount": "10"}
  config = TransformationConfig(
      type="rename", column="missing", params={"to": "x"})

  assert transform.apply(row, config) == {"amount": "10"}


def test_cast_float():
  transform = CastTransform()
  row = {"amount": "10.5"}
  config = TransformationConfig(
      type="cast", column="amount", params={"to_type": "float"})

  result = transform.apply(row, config)

  assert result["amount"] == 10.5
  assert isinstance(result["amount"], float)


def test_cast_bool():
  transform = CastTransform()
  config = TransformationConfig(
      type="cast", column="flag", params={"to_type": "bool"})

  assert transform.apply({"flag": "true"}, config)["flag"] is True
  assert transform.apply({"flag": "no"}, config)["flag"] is False


def test_cast_null_value_is_left_alone():
  transform = CastTransform()
  config = TransformationConfig(
      type="cast", column="amount", params={"to_type": "float"})

  assert transform.apply({"amount": None}, config) == {"amount": None}


def test_derive_expression_uses_row_fields():
  transform = DeriveTransform()
  row = {"amount": 10, "tax": 2}
  config = TransformationConfig(
      type="derive", column="total", params={"expression": "amount + tax"})

  assert transform.apply(row, config)["total"] == 12


def test_derive_date_helper_function():
  transform = DeriveTransform()
  row = {"order_ts": datetime.datetime(2026, 6, 1, 12, 30)}
  config = TransformationConfig(
      type="derive",
      column="order_date",
      params={"expression": "date(order_ts)"})

  assert transform.apply(row, config)["order_date"] == datetime.date(
      2026, 6, 1)


def test_derive_cannot_reach_builtins():
  transform = DeriveTransform()
  config = TransformationConfig(
      type="derive",
      column="x",
      params={"expression": "__import__('os').system('echo hi')"})

  try:
    transform.apply({}, config)
    assert False, "expected simpleeval to reject this expression"
  except Exception:  # noqa: BLE001 -- any rejection is the point of this test
    pass
