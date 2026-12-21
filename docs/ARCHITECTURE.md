# Trimarr Architecture & Technical Reference

This document captures Trimarr's runtime design, Dispatcharr hook targets, Redis load accounting, and compatibility invariants for maintainers and coding agents.

---

## 1. Problem Statement & Core Mechanism

Out of the box, Dispatcharr orders active M3U account profiles (`M3UAccountProfile`) with the default profile first, followed by secondary profiles in database order:

```python
default_profile = next((obj for obj in m3u_profiles if obj.is_default), None)
profiles = [default_profile] + [obj for obj in m3u_profiles if not obj.is_default]
```

Because `default_profile` always sits at index `0`, new streams saturate the default profile up to `max_streams` before spilling over to `cred2`, `cred3`, etc.

Trimarr replaces that linear walk order with **least-connections selection** across all active profiles in the account without mutating Dispatcharr's database rows or cached ORM objects.

---

## 2. Runtime Hook Surface (`plugin.py`)

`Plugin.__init__()` installs wrappers across six Dispatcharr subsystems via `importlib.import_module(...)` (avoiding `sys.modules.get(...)` before importing so Python's per-module import lock prevents partial-module races during concurrent plugin/leader startup):

| Hook Key | Target Module & Symbols | Purpose |
| :--- | :--- | :--- |
| `queryset_iter` | `django.db.models.query.QuerySet.__iter__` | Intercepts `M3UAccountProfile` QuerySet evaluation only when inside `_SELECTION_CTX`. |
| `channels` | `apps.channels.models.Channel.get_stream`, `Stream.get_stream` | Opens `_profile_selection_context` for live TV channels and direct stream/preview lookups (skips `Stream.get_stream` if `preferred_profile_id` is explicitly passed). |
| `live_proxy` | `apps.proxy.live_proxy.url_utils` (`pick_stream_m3u_profile_id`, `get_stream_info_for_switch`, `get_alternate_streams`) + consumer bindings (`input.manager`, `views`, `services.channel_service`) | Opens `_profile_selection_context` for live proxy profile picking, stream switching, and alternate stream failover, rebinding already-imported `from ..url_utils import ...` references and pinning switch lookups to the profile selected by `get_alternate_streams` even under `tie_breaker="random"`. Preserves active reusable preview sessions in `pick_stream_m3u_profile_id`. |
| `vod_proxy` | `apps.proxy.vod_proxy.views._get_m3u_profile` | Selects the least-used profile with capacity for new VOD sessions while preserving active/allowed sticky HTTP `Range` sessions and retrying remaining sorted candidates on capacity races. |
| `timeshift` | `apps.timeshift.views._prepare_catchup_stream_attempt` | Walks active profiles in least-used order for XC catch-up streams (`reserve=True` default, early-returning on missing `stream_id`) while preserving the default profile's timezone context. |
| `m3u_utils` | `apps.m3u.utils.get_allowed_m3u_profiles` | Sorts user-allowed profile lists per M3U account in least-used order. |

`Plugin` holds no strong module-global self-reference: `_ACTIVE_PLUGIN_REF` is a `weakref.ref` (with PEP 562 `__getattr__` preserving read access to `ACTIVE_PLUGIN`), so Dispatcharr's `PluginManager._registry[key].instance` remains the sole strong owner. Every installed wrapper carries `_is_trimarr_patched = True`, a per-instance `_trimarr_hook_token`, and `_trimarr_prev_fn` (preserving any third-party wrapper stacked on top while avoiding double-wrapping across hot updates and upgrades from legacy `v1.2.1` wrappers). Each wrapper snapshots `plugin = _get_active_plugin()` once at entry to prevent concurrent `NoneType` races when the loader thread stops or replaces the plugin mid-selection.

`Plugin.stop(context)` detaches `self._finalizer`, restores only attributes whose `_trimarr_hook_token` matches that generation (falling back to `url_utils._trimarr_orig_<fn>` for consumer modules imported after `__init__()`), reads `log_level` from `context["settings"]` / `_cached_settings` / `_stop_state` (zero DB queries inside Dispatcharr's locked disable/delete transaction), and clears `_ACTIVE_PLUGIN_REF`. When a sibling worker drops or replaces `LoadedPlugin` without calling `stop()`, `weakref.finalize` (`atexit = False`) runs the exact same token-scoped cleanup automatically so zero zombie hooks or post-uninstall DB queries survive.

---

## 3. Selection Context & Shallow-Copy Reordering Invariants

### Thread-Local Selection Scoping (`_SELECTION_CTX`)
- `_profile_selection_context(source)` increments a thread-local depth counter and pushes a label (e.g., `live:Channel.get_stream`).
- `_pause_selection_context()` temporarily zeros depth when Trimarr runs its own internal ORM lookups (such as reading `PluginConfig` in `_get_plugin_config()`) so Django QuerySet evaluation never recurses into `patched_iter`.
- Fast-path exits in `patched_iter` check `_in_selection_context()` and `qs_self.model.__name__ == "M3UAccountProfile"` **before** querying `is_enabled()` to avoid recursion and unnecessary DB overhead on unrelated queries.

### Shallow-Copy `is_default` Reordering (`_reorder_profiles_for_default_walk`)
- Evaluates `raw_items` once and caches the reordered list on the `QuerySet` instance (`qs_self._trimarr_reordered_cache`). Two back-to-back iterations of the same `m3u_profiles` QuerySet (first finding `default_profile`, then collecting `not is_default`) are guaranteed to observe the exact same order, even when `tie_breaker="random"`.
- Checks that at least one active profile exists and that an active default profile is present; if not, passes `items` through unchanged so callers still detect `default_profile is None`.
- Clones each profile with `copy.copy(prof)`, records `_trimarr_orig_is_default`, and sets `is_default = True` only on the winning (index `0`) active profile copy and `False` on the rest. Dispatcharr's own `[default_profile] + [not is_default]` comprehension then walks profiles in least-connections order without ever mutating persisted ORM objects.

---

## 4. Load Accounting, `ServerGroup` Pools & Tie-Breakers

### Effective Load Calculation (`_read_profile_pool_counts`) & Snapshotting
When Redis (`core.utils.RedisClient.get_client()`) is available:
1. Trimarr imports `apps.m3u.connection_pool` and reads each profile's counts **once per selection** into a `load_snapshot` dict (passing both `_config` and `_load_snapshot` into sorting and logging to avoid duplicate DB queries, Redis round-trips, TOCTOU log drift, and repeated `ServerGroup` credential-transform log spam):
   - Per-profile counter (`profile_connections:{id}`).
   - Shared `ServerGroup` credential counter (`server_group_connections:{group_id}:{fingerprint}`) computed once via `_credential_counter_key(...)` when available (falling back to the public helpers otherwise).
2. **Effective load** is `max(prof_count, cred_count)`, preventing multiple logical profiles backed by the same `ServerGroup` credential from undercounting shared provider usage.
3. Profiles with `max_streams == 0` are treated as unlimited capacity (`has_capacity = True`). Note: Dispatcharr does not increment `profile_connections:{id}` for Redirect-mode streams or `max_streams=0` profiles, so `tie_breaker="random"` is required to distribute those connections evenly.
4. **Redis Unavailable / Error Fallback:** Guards Redis reads inside `QuerySet.__iter__` and `_reorder_profiles_for_default_walk`; logs a `[Trimarr]` warning and falls back cleanly to Dispatcharr's default linear profile order without crashing stream selection.

### Sort Order (`sort_profiles_least_used`)
1. Profiles with available capacity (`has_capacity == True`) always sort before full profiles.
2. Fewer `effective_count` active connections sort first.
3. Ties are broken by the configured `tie_breaker`:
   - `default_first`: `(not has_capacity, effective_count, not orig_default, prof_id)`
   - `utilization`: `(not has_capacity, effective_count, effective_count / max_streams, not orig_default, prof_id)` (`0.0` when `max_streams == 0`)
   - `random`: `(not has_capacity, effective_count, random.random(), prof_id)`

---

## 5. Compatibility & Operational Invariants

- **VOD HTTP `Range` Session Stickiness & Race Safety:** Before choosing a profile in `_hook_vod_proxy_views`, Trimarr loads the active allowed `candidates` and inspects Redis hash `vod_persistent_connection:{session_id}`. If `m3u_profile_id` is sticky and still present in `candidates`, Trimarr delegates straight to the original `_get_m3u_profile` so mid-playback seeks reuse the existing upstream slot/connection; stale/disallowed sticky IDs fall through to least-used selection. When calling `orig_get_m3u_profile` for a candidate, Trimarr passes `restrict_to_profile_ids=[candidate.id]` so a capacity race returns `None` and advances to the next least-used candidate instead of falling back linearly to `default_profile`. Explicit `profile_id` overrides and `restrict_to_profile_ids` allowlists are honored.
- **Timeshift / Catch-Up Timezone Preservation:** `_hook_timeshift_views` applies only when `profile is None` and `m3u_account.account_type == "XC"`, preserves Dispatcharr's `reserve=True` default, early-returns on missing `stream_id` (avoiding false capacity-exhausted logs), verifies an active `default_profile` exists (which Dispatcharr uses for `server_info` timezone metadata), and invokes `orig_prepare(..., profile=candidate)` across least-used candidates until one succeeds or all report capacity blocks.
- **Zero-Restart Lifecycle & Fail-Closed Deletion Across uWSGI/Celery Workers (Dispatcharr `v0.35.0+`):** Because `proxy_internals` declares `requires_restart: False`, Dispatcharr propagates installs, enables, updates (ZIP overwrite or repo update), disables, and removals via per-plugin revisions in `.reload_state.json` polled every 10s by each worker's `plugin-leader-election` thread (reloading directly from source via `_PluginSourceLoader`). `_lookup_plugin_config()` queries Dispatcharr's persisted `PluginConfig` model (matching `_dispatcharr_plugin_<key>`, `plugins.<key>`, folder key, `key__iexact="trimarr"`, or `name__iexact="trimarr"`) with `_cached_settings` and `DEFAULT_SETTINGS` fallbacks when `PluginConfig` is unavailable. During the ≤10s convergence window after deletion/disable, `is_enabled()` fails closed (`False`). Once a sibling worker drops or replaces the plugin instance, `weakref.finalize` automatically restores every owned hook (including late-imported `live_proxy` consumer bindings) with zero post-uninstall DB queries and allows the old module to be garbage-collected.
- **Logging & UI Actions:**
  - `log_level`: `standard` logs actual profile overrides, lifecycle events, and warnings (`INFO`); `verbose` logs every evaluation, single-profile passthrough, and sticky session preservation (`INFO`); `errors` suppresses non-warning logs to `DEBUG`.
  - `run()` executes on Dispatcharr's **Celery worker** process (not uWSGI stream workers). `status_check` reports Trimarr's active `version`, checks that all hooked symbols (including `Stream.get_stream` and loaded `live_proxy` consumer bindings) belong to the current generation (`_trimarr_hook_token`), sets `is_hooked = all(...)`, and reports `"status": "partial"` if any hook target is unattached or stale. `inspect_profiles` snapshots live Redis load across active `M3UAccount` rows (warning with `"status": "partial"` when Redis is unavailable and marking accounts without an active default profile).
