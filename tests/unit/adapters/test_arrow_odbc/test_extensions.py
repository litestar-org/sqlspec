"""Unit tests for arrow-odbc extension package boundaries."""

import pytest

from sqlspec.utils.module_loader import import_optional

if import_optional("arrow_odbc") is None:
    pytest.skip("arrow_odbc native library unavailable", allow_module_level=True)

from sqlspec.adapters.arrow_odbc.core import quote_bracket_identifier, strip_bracket_quotes
from sqlspec.adapters.arrow_odbc.litestar.store import _validate_arrow_odbc_table_name


def test_bracket_quoting_and_stripping() -> None:
    """Bracket identifier quoting and quote stripping round-trips correctly."""
    assert quote_bracket_identifier("users") == "[users]"
    assert quote_bracket_identifier("user]name") == "[user]]name]"
    assert strip_bracket_quotes("[users]") == "users"
    assert strip_bracket_quotes("[user]]name]") == "user]name"
    assert strip_bracket_quotes('"users"') == "users"
    assert strip_bracket_quotes('""users""') == '"users"'
    assert strip_bracket_quotes("plain") == "plain"


@pytest.mark.parametrize("bad_table", ["sessions\n", "[sessions\n]", '"sessions\n"', 'dbo."sessions\n"'])
def test_arrow_odbc_store_rejects_trailing_newline_table_names(bad_table: str) -> None:
    """Store table validation must reject segments containing trailing newlines."""
    with pytest.raises(ValueError, match="Invalid table name"):
        _validate_arrow_odbc_table_name(bad_table)
