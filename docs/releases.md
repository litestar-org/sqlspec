# SQLSpec Releases

SQLSpec follows structured release cadences, transparent versioning policies, and automated build pipelines across all supported database drivers and compiled C-extension wheels.

## Version Numbering

SQLSpec adheres to [Semantic Versioning (SemVer 2.0.0)](https://semver.org/) and [PEP 440](https://peps.python.org/pep-0440/) using the `<major>.<minor>.<patch>` scheme:

- **Major (`X.0.0`)**: Introduces backwards-incompatible API changes or major architectural redesigns. Breaking changes are announced in advance with deprecation warnings in prior minor releases whenever feasible.
- **Minor (`0.Y.0` or `X.Y.0`)**: Adds new functionality, database adapters, query builder capabilities, or performance optimizations in a backwards-compatible manner.
- **Patch (`0.Y.Z` or `X.Y.Z`)**: Includes backwards-compatible bug fixes, driver compatibility corrections, performance refinements, and documentation updates.

## Pre-Release Versions

Prior to a new major or significant minor release, SQLSpec publishes preview builds using `<major>.<minor>.<patch>-<stage>.<number>`:

- **Alpha (`alpha.N`)**: Early developer preview for testing new features, public API additions, and experimental adapter implementations.
- **Beta (`beta.N`)**: Feature-complete preview. Core APIs are frozen; testing focuses on edge cases, multi-database contract conformance, and integration stability.
- **Release Candidate (`rc.N`)**: Final validation build under a complete feature freeze. Only critical regression fixes are accepted before the official release.

## Maintenance and Deprecation Policy

At any given time, the Litestar organization actively maintains:

- The current release series.
- The previous release series for critical security and regression fixes.

When an existing API, parameter, or driver feature is scheduled for retirement:

1. A deprecation notice and runtime warning (`DeprecationWarning`) is introduced in a **minor** release with an explicit target removal version.
2. During pre-1.0 (`0.Y.Z`) releases, the deprecated feature stays available until that target minor release.
3. After `1.0.0`, the deprecated feature stays available for the rest of that major release series and is removed in the next **major** release.

## Release Workflow and CI/CD Pipeline

### Local Release Preparation

Maintainers prepare releases via `Makefile` targets powered by `bump-my-version`:

```bash
make release bump=patch
make pre-release version=0.70.0-alpha.1
```

### Automated Publishing (.github/workflows/publish.yml)

When a GitHub Release is published, CI automatically executes:

1. **Source and Pure-Python Distributions**: Builds standard `sdist` and pure-Python wheel packages without adding `librt` to core dependencies.
2. **Compiled Mypyc Wheels**: Compiles C-extensions via `hatch-mypyc` across Linux, macOS, and Windows for Python `3.11` through `3.15`, injecting `librt>=0.17.0` into compiled wheel metadata via `tools/hatch_build.py`.
3. **Profile-Guided Optimization (PGO) & LTO**: Builds Linux (GCC) and macOS (Apple Clang ThinLTO) wheels using three-stage PGO + LTO over `tools/scripts/pgo_training.py`, and Windows (MSVC) wheels with `/GL` + `/LTCG`.
4. **Smoke Verification**: Runs `tools/scripts/mypyc_smoke.py` across compiled wheel artifacts before publishing to [PyPI](https://pypi.org/project/sqlspec/).

### Compiled wheel build hook and limitations

SQLSpec keeps the opt-in `tools/hatch_build.py` hook for compiled wheel builds. The hook stays disabled for pure-Python wheels and ships inside the source distribution so compiled builds from source still work.

- **Conditional `librt` dependency**: Mypyc compiles `librt` imports into unconditional C-API capsule lookups at module load, bypassing `try` and `except ImportError` fallbacks. Because `hatch-mypyc` does not add `librt` and no PEP 508 marker separates compiled wheels from pure-Python wheels, the hook appends `librt>=0.17.0` only when the `mypyc` wheel hook runs.
- **Python 3.12+ async exception patch**: Mypy 2.5.0 still calls the deprecated three-argument generator `throw()` in `misc_ops.c`. The hook rewrites the temporary build copy to call single-argument `throw(value)` on Python 3.12 and newer so strict deprecation warning filters do not mask database errors.
- **Capsule header include order**: Mypy 2.5.0 includes standard C headers before `Python.h` in `librt_random_api.c`, `librt_random_api.h`, and `librt_threading_api.h` ([python/mypy#21433](https://github.com/python/mypy/issues/21433)). Under `multi_file = true` and GCC `-Werror`, the hook reorders those includes in temporary build copies and sibling headers to prevent `_POSIX_C_SOURCE` redefinition errors.

Because `hatch-mypyc` runs `mypycify` in a child `setup.py build_ext` subprocess with no hook before compilation, `tools/hatch_build.py` installs a temporary `sitecustomize.py` on `PYTHONPATH`. It patches only temporary build copies, leaves `site-packages` untouched, and removes the temporary directory during finalization.

Keep these limitations in mind when maintaining or installing compiled releases:

- **Different wheel metadata**: Compiled wheels declare `Requires-Dist: librt>=0.17.0`, while pure-Python wheels and the source distribution omit it and `pyproject.toml` keeps `dependencies` static. Universal lockfile resolvers that read metadata from the pure-Python wheel or source distribution and install a compiled wheel on another platform can omit `librt`.
- **Pure-Python `librt` handling**: `sqlspec/driver/_wire.py` and `sqlspec/driver/_wire_arrow.py` guard the unboxed `librt` row-writing path on whether `_wire` is compiled, so pure-Python installs with `librt` present use column-wise `bytes` interleaving instead. SQLSpec still keeps `librt` out of core `dependencies` so pure-Python installs do not pull in an extra C-extension dependency.
- **Mypy upgrade coupling**: Each runtime patch matches exact text from mypy 2.5.0 and skips silently if upstream text changes. Re-check `tools/hatch_build.py` and run `tests/unit/tools/test_mypyc_config.py` and `tools/scripts/mypyc_smoke.py --require-compiled` on every mypy upgrade.
- **Removal conditions**: Remove the runtime patches after upstream mypy fixes `misc_ops.c` and [python/mypy#21433](https://github.com/python/mypy/issues/21433). Remove the metadata step only when either declaring `librt` in core dependencies (for example, with `platform_python_implementation != 'PyPy'`) or stopping compiled `librt` imports.

## See Also

- [Changelog](changelog.md) — Release notes, detailed change lists, and upgrade instructions.
- [Contribution Guide](contributing/index.md) — Development workflow, testing standards, and documentation authoring.
