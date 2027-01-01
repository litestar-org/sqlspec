"""Package-level pytest configuration for Litestar extension unit tests."""

import os
from collections.abc import Generator

import pytest

from sqlspec.extensions.litestar._compat import HAS_V3_DI
from sqlspec.utils.concurrency import EAGER_TASKS_ENV


@pytest.fixture(scope="package", autouse=True)
def disable_eager_tasks_on_litestar_v3() -> Generator[None, None, None]:
    """Disable Python 3.12+ eager tasks under Litestar 3 where AsyncTestClient uses AnyIO task groups."""
    if not HAS_V3_DI:
        yield
        return
    previous = os.environ.get(EAGER_TASKS_ENV)
    os.environ[EAGER_TASKS_ENV] = "0"
    try:
        yield
    finally:
        if previous is None:
            os.environ.pop(EAGER_TASKS_ENV, None)
        else:
            os.environ[EAGER_TASKS_ENV] = previous
