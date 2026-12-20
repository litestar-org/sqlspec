"""Shared Oracle-family integration contracts."""

from tests.integration.adapters._shared import install_shared_tests
from tests.integration.adapters.oracle._lob_fetch_contract import (
    test_async_oracle_lob_fetch_contract,
    test_sync_oracle_lob_fetch_contract,
)

install_shared_tests(globals(), "oracle")

__all__ = ("test_async_oracle_lob_fetch_contract", "test_sync_oracle_lob_fetch_contract")
