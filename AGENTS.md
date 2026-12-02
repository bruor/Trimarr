# Trimarr Workspace Rules

Trimarr is a standalone Python plugin for Dispatcharr that performs least-connections load balancing across active M3U account profiles (`M3UAccountProfile`).

## Repository Layout
- `plugin.json`: Dispatcharr plugin manifest (`manifest_version: 2`).
- `plugin.py`: `Plugin` implementation and runtime hooks.
- `tests/test_trimarr.py`: Unit test suite mocking Dispatcharr and Redis state.
- `.github/workflows/release.yml`: Runs unit tests and packages `trimarr.zip` on `main`.

## Development Guidelines
- Keep `version` synchronized between `plugin.json` and `Plugin.version` in `plugin.py`.
- Keep all runtime dependencies self-contained (stdlib + Dispatcharr's existing Python environment) for clean `trimarr.zip` packaging.
- Preserve compatibility with Dispatcharr's `PluginConfig` live settings, `ServerGroup` shared pools, VOD session stickiness, and timeshift timezone behavior.

## Verification Commands
- **Run unit tests**: `python3 -m unittest discover -s tests -v`
