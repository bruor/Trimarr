# Trimarr Workspace Rules

Trimarr is a standalone Python plugin for Dispatcharr that performs least-connections load balancing across active M3U account profiles (`M3UAccountProfile`).

## Repository Layout
- `plugin.json`: Dispatcharr plugin manifest (`manifest_version: 2`).
- `plugin.py`: `Plugin` implementation and runtime hooks.
- `docs/ARCHITECTURE.md`: Runtime hook surface, reordering invariants, Redis load math, and Dispatcharr compatibility details.
- `tests/test_trimarr.py`: Unit test suite mocking Dispatcharr and Redis state.
- `.github/workflows/release.yml`: Runs unit tests and packages `trimarr.zip` on `main`.

## Development Guidelines
- Read and keep `docs/ARCHITECTURE.md` up to date when changing hook targets, load calculation, tie-breaking, or session/timezone compatibility behavior.
- Keep `version` synchronized between `plugin.json` and `Plugin.version` in `plugin.py`.
- **Manifest-driven releases:** `.github/workflows/release.yml` only creates a new `v<version>` GitHub Release and `trimarr.zip` when `v<version>` does not already exist on `origin`. Always bump `version` (`X.Y.Z`) in both `plugin.json` and `plugin.py` when shipping plugin changes for release.
- Import Dispatcharr internal modules via `importlib.import_module(...)` (not `sys.modules.get(...)` before importing) to avoid partial-module races during concurrent worker/leader startup.
- Keep all runtime dependencies self-contained (stdlib + Dispatcharr's existing Python environment) for clean `trimarr.zip` packaging.
- Preserve compatibility with Dispatcharr's `PluginConfig` live settings, `ServerGroup` shared pools, VOD session stickiness, and timeshift timezone behavior.

## Verification Commands
- **Run unit tests**: `python3 -m unittest discover -s tests -v`
