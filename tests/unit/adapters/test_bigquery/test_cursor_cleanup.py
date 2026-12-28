"""BigQuery cursor resource cleanup tests."""

from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.bigquery import BigQueryCursor


@pytest.mark.parametrize("state", ["PENDING", "RUNNING"])
def test_cursor_exit_cancels_active_job_and_releases_reference(state: str) -> None:
    cursor = BigQueryCursor(MagicMock())
    job = MagicMock(state=state)
    cursor.job = job

    cursor.__exit__(None, None, None)

    job.cancel.assert_called_once_with()
    assert cursor.job is None


def test_cursor_exit_releases_completed_job_without_cancelling() -> None:
    cursor = BigQueryCursor(MagicMock())
    job = MagicMock(state="DONE")
    cursor.job = job

    cursor.__exit__(None, None, None)

    job.cancel.assert_not_called()
    assert cursor.job is None


def test_cursor_enter_returns_self_and_isolates_concurrent_jobs() -> None:
    shared_connection = MagicMock(spec=["query"])
    cursor_a = BigQueryCursor(shared_connection)
    cursor_b = BigQueryCursor(shared_connection)

    with cursor_a as entered_a, cursor_b as entered_b:
        assert entered_a is cursor_a
        assert entered_b is cursor_b
        assert entered_a is not shared_connection
        job_a = MagicMock(state="RUNNING")
        job_b = MagicMock(state="RUNNING")
        entered_a.job = job_a
        entered_b.job = job_b
        assert cursor_a.job is job_a
        assert cursor_b.job is job_b
        assert not hasattr(shared_connection, "job")

    job_a.cancel.assert_called_once_with()
    job_b.cancel.assert_called_once_with()
    assert cursor_a.job is None
    assert cursor_b.job is None
