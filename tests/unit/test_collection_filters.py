"""Tests for the root collection filters: backend selection and opt-in engine suites."""

from pathlib import Path
from typing import Any, cast

import pytest

from tests.conftest import _OPTIONAL_ENGINE_SUITES, pytest_collection_modifyitems

__all__ = (
    "test_only_backends_keeps_unmarked_and_matching_items",
    "test_only_backends_rejects_unknown_names",
    "test_optional_suite_is_skipped_without_opt_in",
    "test_optional_suite_runs_with_cli_flag",
    "test_optional_suite_runs_with_env_var",
)

_SUITE_IDS = [suite[0] for suite in _OPTIONAL_ENGINE_SUITES]
_MISSPELLED_BACKEND = "postgress"  # codespell:ignore postgress


@pytest.mark.parametrize(
    ("marks", "only_backends", "kept"),
    [
        pytest.param((), "postgres", True, id="unmarked-kept"),
        pytest.param(("postgres",), "postgres,cockroach", True, id="matching-kept"),
        pytest.param(("postgres", "oracle"), "oracle", True, id="multi-backend-kept"),
        pytest.param(("oracle",), "postgres,cockroach", False, id="foreign-deselected"),
        pytest.param(("oracle",), "", True, id="no-filter-kept"),
    ],
)
def test_only_backends_keeps_unmarked_and_matching_items(
    request: pytest.FixtureRequest, marks: tuple[str, ...], only_backends: str, kept: bool
) -> None:
    """A shard keeps unmarked items and items for its backends and deselects every other backend."""
    config = _StubConfig({"--only-backends": only_backends})
    item = _item(request, marks)
    items = [item]

    pytest_collection_modifyitems(cast("pytest.Config", config), items)

    assert (item in items) is kept
    assert (item in config.hook.deselected) is not kept


def test_only_backends_rejects_unknown_names(request: pytest.FixtureRequest) -> None:
    """A misspelled backend fails the run instead of deselecting every backend-marked item."""
    config = _StubConfig({"--only-backends": _MISSPELLED_BACKEND})

    with pytest.raises(pytest.UsageError, match=_MISSPELLED_BACKEND):
        pytest_collection_modifyitems(cast("pytest.Config", config), [_item(request, ("postgres",))])


@pytest.mark.parametrize("suite", _OPTIONAL_ENGINE_SUITES, ids=_SUITE_IDS)
def test_optional_suite_is_skipped_without_opt_in(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, suite: tuple[str, str, str, str, str | None]
) -> None:
    """An optional engine suite is skipped by default, and CI=true alone does not enable it."""
    monkeypatch.setenv("CI", "true")
    item = _item(request, (suite[0],))

    pytest_collection_modifyitems(cast("pytest.Config", _StubConfig({})), [item])

    assert item.get_closest_marker("skip") is not None


@pytest.mark.parametrize("suite", _OPTIONAL_ENGINE_SUITES, ids=_SUITE_IDS)
def test_optional_suite_runs_with_cli_flag(
    request: pytest.FixtureRequest, suite: tuple[str, str, str, str, str | None]
) -> None:
    """The suite's command line flag enables it."""
    item = _item(request, (suite[0],))

    pytest_collection_modifyitems(cast("pytest.Config", _StubConfig({suite[1]: True})), [item])

    assert item.get_closest_marker("skip") is None


@pytest.mark.parametrize("suite", _OPTIONAL_ENGINE_SUITES, ids=_SUITE_IDS)
def test_optional_suite_runs_with_env_var(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch, suite: tuple[str, str, str, str, str | None]
) -> None:
    """The suite's environment variable enables it."""
    monkeypatch.setenv(suite[2], "1")
    item = _item(request, (suite[0],))

    pytest_collection_modifyitems(cast("pytest.Config", _StubConfig({})), [item])

    assert item.get_closest_marker("skip") is None


@pytest.fixture(autouse=True)
def _clear_optional_suite_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Remove opt-in variables inherited from the shell so each case starts disabled."""
    monkeypatch.delenv("CI", raising=False)
    for suite in _OPTIONAL_ENGINE_SUITES:
        monkeypatch.delenv(suite[2], raising=False)


class _StubHook:
    def __init__(self) -> None:
        self.deselected: list[pytest.Item] = []

    def pytest_deselected(self, items: list[pytest.Item]) -> None:
        self.deselected.extend(items)


class _StubConfig:
    def __init__(self, options: dict[str, Any]) -> None:
        self.options = options
        self.hook = _StubHook()

    def getoption(self, name: str, default: Any = None) -> Any:
        return self.options.get(name, default)


class _StubItem(pytest.Item):
    def runtest(self) -> None:
        return None


def _item(request: pytest.FixtureRequest, marks: tuple[str, ...]) -> pytest.Item:
    item = _StubItem.from_parent(request.session, name=f"stub_{'_'.join(marks) or 'unmarked'}", path=Path(__file__))
    for mark in marks:
        item.add_marker(mark)
    return item
