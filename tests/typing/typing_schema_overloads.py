"""Static analyzer contract tests for driver to_schema overloads."""

from typing import Any, assert_type

import msgspec

from sqlspec.driver._common import CommonDriverAttributesMixin
from sqlspec.driver._routing import SyncRoutingSession


class _UserStruct(msgspec.Struct):
    id: int
    name: str


def check_common_driver_to_schema_overloads() -> None:
    row: dict[str, Any] = {"id": 1, "name": "Alice"}
    rows: list[dict[str, Any]] = [row]

    assert_type(CommonDriverAttributesMixin.to_schema(row, schema_type=_UserStruct), _UserStruct)
    assert_type(CommonDriverAttributesMixin.to_schema(rows, schema_type=_UserStruct), list[_UserStruct])
    assert_type(CommonDriverAttributesMixin.to_schema(row), dict[str, Any])
    assert_type(CommonDriverAttributesMixin.to_schema(rows), list[dict[str, Any]])


def check_routing_session_to_schema_overloads() -> None:
    row: dict[str, Any] = {"id": 1, "name": "Alice"}
    rows: list[dict[str, Any]] = [row]

    assert_type(SyncRoutingSession.to_schema(row, schema_type=_UserStruct), _UserStruct)
    assert_type(SyncRoutingSession.to_schema(rows, schema_type=_UserStruct), list[_UserStruct])
    assert_type(SyncRoutingSession.to_schema(row), dict[str, Any])
    assert_type(SyncRoutingSession.to_schema(rows), list[dict[str, Any]])
