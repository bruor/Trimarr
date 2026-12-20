---
trigger: model_decision
description: Guidelines for developing, editing, testing, or packaging Dispatcharr Python plugins (manifest_version 2, capability declarations, hook verification, and self-contained ZIP packaging).
---

# Dispatcharr Plugin Development Rules

Follow these rules whenever creating, modifying, testing, or packaging a Dispatcharr Python plugin (`plugin.json`, `plugin.py`, `tests/`):

1. **Verify against Dispatcharr upstream:**
   - Before writing or changing runtime hooks, monkey-patches, Redis keys, Django model/view imports, or `plugin.json` fields/actions/capabilities, verify exact signatures and behavior against Dispatcharr's `Plugins.md` and `apps/plugins/` / `apps/` source (use the sibling `../Dispatcharr/` checkout if present locally).
   - Never assume undocumented internal method signatures without checking Dispatcharr source.

2. **Manifest v2, Capabilities & Manifest-Driven Releases:**
   - Declare `"manifest_version": 2` in `plugin.json` and list all required capabilities accurately (e.g. `outbound_network`, `proxy_internals`, `user_data`, `background_tasks`, `filesystem_write`).
   - Use pure numeric dotted semver strings (`X.Y.Z`) so Dispatcharr's `version_utils.get_plugin_status()` can accurately compare installed vs. repository versions.
   - Keep `version` identical between `plugin.json` and `Plugin.version` in `plugin.py`.
   - **Manifest-driven release rule:** GitHub Actions only builds and publishes `Trimarr-<version>.zip` when the corresponding tag (`v<version>` for Trimarr) does not already exist on `origin` (or when manually re-run via `workflow_dispatch`). Before committing/pushing plugin code changes intended for release, increment `version` in **both** `plugin.json` and `plugin.py`.

3. **Self-Contained ZIP Packaging:**
   - Plugins are distributed as versioned ZIP archives (`Trimarr-<version>.zip`, structured as `build/<slug>/` containing `plugin.json`, `plugin.py`, `README.md`, and optional `logo.png`).
   - Keep runtime dependencies self-contained: use only the Python standard library or packages already bundled by Dispatcharr (such as `requests`, `django`, `redis`, `celery`). Do not rely on `external_dependencies` to auto-install third-party packages.

4. **Lifecycle, Hook Safety & Multi-Worker Realities:**
   - Always implement `stop(context)` to cleanly unhook/restore wrapped Dispatcharr functions (only overwriting an attribute if it is still your wrapper) and clear module-level references on disable, reload, or delete. Keep `stop()` fast, read settings from `context` rather than hitting the DB inside the locked disable/delete transaction, and avoid closing DB connections.
   - Always import Dispatcharr modules via `importlib.import_module(...)` rather than reading `sys.modules.get(...)` before importing, so Python's per-module import lock waits for any concurrent startup initialization across `PluginManager` / `plugin-leader-election` threads and never returns a partially initialized module.
   - Check for direct `from module import fn` bindings in Dispatcharr consumer modules (such as `live_proxy/input/manager.py`, `live_proxy/views.py`, `services/channel_service.py`)—patching only the defining module misses already-imported references.
   - Remember Dispatcharr v0.34+ multi-worker realities: manual `run()` actions execute on **Celery workers** (not uWSGI stream workers), and sibling workers unload deleted plugins without calling `stop()`—so `is_enabled()` must fail closed if `PluginConfig` is queryable and absent.
   - Guard global hot paths (especially `QuerySet.__iter__`) with `try/except` fallbacks on Redis errors so transient outages fall back to Dispatcharr's default order instead of raising. Snapshot `PluginConfig` and Redis counts once per selection rather than re-querying inside loops or log helpers.
   - Log through `context.get("logger")` in `run()` actions when provided, and never log credentials or stream passwords.

5. **Testing Against Reality:**
   - Keep test mocks strictly aligned with real Dispatcharr signatures and edge cases (prefer adding signature/contract parity checks against `../Dispatcharr/` when present). Test `stop()`, reload idempotency, consumer-module bindings, transient Redis failures, deleted `PluginConfig`, and clean up `sys.modules` in `tearDown`.
