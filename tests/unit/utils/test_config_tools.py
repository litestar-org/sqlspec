"""Unit tests for parse_mysql_dsn key-aware coercion and scheme validation."""

from typing import Any

import pytest

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.config_tools import parse_mysql_dsn


@pytest.mark.parametrize(
    ("dsn", "expected"),
    [
        (
            "mysql://u:p@db.internal:3306/app?password=12345&user=456&database=123&host=123",
            {"user": "456", "password": "12345", "host": "123", "port": 3306, "database": "123"},
        ),
        (
            "MYSQL://u:p@db.internal/app?password=true&ssl_verify_cert=0&ssl_verify_identity=1",
            {
                "user": "u",
                "password": "true",
                "host": "db.internal",
                "database": "app",
                "ssl_verify_cert": False,
                "ssl_verify_identity": True,
            },
        ),
        (
            "mariadb://u:p@db.internal/app?password=false&connect_timeout=2.5&port=3307",
            {
                "user": "u",
                "password": "false",
                "host": "db.internal",
                "database": "app",
                "connect_timeout": 2.5,
                "port": 3307,
            },
        ),
        (
            "mysql://u:p@db.internal/app?password=a+b&ssl=true",
            {"user": "u", "password": "a+b", "host": "db.internal", "database": "app", "ssl": "true"},
        ),
        (
            "mysql://u:p@db.internal/app?password=",
            {"user": "u", "password": "", "host": "db.internal", "database": "app"},
        ),
        (
            "host=123;port=3306;password=12345;database=456;autocommit=0;ssl_verify_cert=1;label=²",
            {
                "host": "123",
                "port": 3306,
                "password": "12345",
                "database": "456",
                "autocommit": False,
                "ssl_verify_cert": True,
                "label": "²",
            },
        ),
    ],
)
def test_parse_mysql_dsn_key_aware_coercion(dsn: str, expected: dict[str, Any]) -> None:
    """parse_mysql_dsn keeps credentials and strings uncoerced and coerces typed options."""
    assert parse_mysql_dsn(dsn) == expected


@pytest.mark.parametrize(
    "dsn",
    [
        "postgres://u:p@db.internal/app",
        "postgresql://u:p@db.internal/app",
        "http://db.internal/app",
        "mysql://u:p@db.internal:notaport/app",
        "mysql://u:p@db.internal/app?ssl_verify_cert=maybe",
    ],
)
def test_parse_mysql_dsn_rejects_invalid_scheme_port_and_booleans(dsn: str) -> None:
    """parse_mysql_dsn rejects non-MySQL schemes, bad ports, and invalid boolean tokens."""
    with pytest.raises(ImproperConfigurationError):
        parse_mysql_dsn(dsn)
