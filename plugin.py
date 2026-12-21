import copy
import importlib
import logging
import os
import random
import sys
import threading
import time
import weakref
from contextlib import contextmanager
from functools import wraps
from typing import Iterable, List, Optional, Tuple

logger = logging.getLogger(__name__)

# Weak reference to the active plugin instance so PluginManager._registry[key].instance
# remains the sole strong owner. Dropping/replacing the plugin on any worker automatically
# triggers hook restoration via weakref.finalize without requiring stop().
_ACTIVE_PLUGIN_REF = None


def _get_active_plugin():
    ref = _ACTIVE_PLUGIN_REF
    return ref() if ref is not None else None


def __getattr__(name: str):
    if name == "ACTIVE_PLUGIN":
        return _get_active_plugin()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")

# Thread-local state to scope QuerySet/profile reordering strictly to stream selection calls
_SELECTION_CTX = threading.local()

# Default settings fallback
DEFAULT_SETTINGS = {
    "enabled": True,
    "tie_breaker": "default_first",
    "log_level": "standard",
}

VALID_LOG_LEVELS = {"standard", "verbose", "errors"}
_UNSET = object()


class _RedisReadError(Exception):
    """Raised when reading profile/pool counters from Redis fails."""


# Direct `from ..url_utils import ...` bindings in Dispatcharr consumer modules
_LIVE_PROXY_CONSUMER_BINDINGS = (
    (
        "apps.proxy.live_proxy.input.manager",
        ("get_alternate_streams", "get_stream_info_for_switch"),
    ),
    (
        "apps.proxy.live_proxy.views",
        ("get_stream_info_for_switch", "pick_stream_m3u_profile_id"),
    ),
    (
        "apps.proxy.live_proxy.services.channel_service",
        ("get_stream_info_for_switch",),
    ),
)
_ALT_PROFILE_HINT_TTL_SECONDS = 30.0
_ALT_PROFILE_HINT_MAX_ENTRIES = 64


def _in_selection_context() -> bool:
    return getattr(_SELECTION_CTX, "depth", 0) > 0


def _current_selection_source() -> str:
    sources = getattr(_SELECTION_CTX, "sources", None)
    return sources[-1] if sources else "live"


def _current_preferred_profile_id() -> Optional[int]:
    preferred = getattr(_SELECTION_CTX, "preferred_profile_ids", None)
    return preferred[-1] if preferred else None


def _record_alt_profile_hints(channel_id, alternate_streams) -> None:
    if channel_id is None or not isinstance(alternate_streams, list):
        return
    hints = getattr(_SELECTION_CTX, "alt_profile_hints", None)
    if hints is None:
        hints = {}
        _SELECTION_CTX.alt_profile_hints = hints
    now = time.monotonic()
    ch_key = str(channel_id)
    for entry in alternate_streams:
        if not isinstance(entry, dict):
            continue
        sid = entry.get("stream_id")
        pid = entry.get("profile_id")
        if sid is None or pid is None:
            continue
        try:
            key = (ch_key, int(sid))
            hints.pop(key, None)
            hints[key] = (int(pid), now)
        except (TypeError, ValueError):
            continue
    while len(hints) > _ALT_PROFILE_HINT_MAX_ENTRIES:
        oldest_key = next(iter(hints))
        hints.pop(oldest_key, None)


def _lookup_alt_profile_hint(channel_id, target_stream_id) -> Optional[int]:
    if channel_id is None or target_stream_id is None:
        return None
    hints = getattr(_SELECTION_CTX, "alt_profile_hints", None)
    if not hints:
        return None
    try:
        key = (str(channel_id), int(target_stream_id))
    except (TypeError, ValueError):
        return None
    item = hints.get(key)
    if item is None:
        return None
    pid, ts = item
    if time.monotonic() - ts > _ALT_PROFILE_HINT_TTL_SECONDS:
        hints.pop(key, None)
        return None
    return pid


@contextmanager
def _profile_selection_context(
    source: str = "live", preferred_profile_id: Optional[int] = None
):
    _SELECTION_CTX.depth = getattr(_SELECTION_CTX, "depth", 0) + 1
    sources = getattr(_SELECTION_CTX, "sources", None)
    if sources is None:
        sources = []
        _SELECTION_CTX.sources = sources
    sources.append(source)
    preferred = getattr(_SELECTION_CTX, "preferred_profile_ids", None)
    if preferred is None:
        preferred = []
        _SELECTION_CTX.preferred_profile_ids = preferred
    preferred.append(preferred_profile_id)
    try:
        yield
    finally:
        _SELECTION_CTX.depth = max(0, getattr(_SELECTION_CTX, "depth", 1) - 1)
        if sources:
            sources.pop()
        if preferred:
            preferred.pop()


@contextmanager
def _pause_selection_context():
    prev_depth = getattr(_SELECTION_CTX, "depth", 0)
    prev_sources = list(getattr(_SELECTION_CTX, "sources", []))
    prev_preferred = list(getattr(_SELECTION_CTX, "preferred_profile_ids", []))
    _SELECTION_CTX.depth = 0
    _SELECTION_CTX.sources = []
    _SELECTION_CTX.preferred_profile_ids = []
    try:
        yield
    finally:
        _SELECTION_CTX.depth = prev_depth
        _SELECTION_CTX.sources = prev_sources
        _SELECTION_CTX.preferred_profile_ids = prev_preferred


def _resolve_hook_base(target_obj, attr_name: str, orig_attr_name: str):
    """
    Resolve `(base_fn, true_orig)` for installing a Trimarr wrapper on `target_obj.attr_name`.
    Preserves third-party wrappers stacked on top of Trimarr while preventing double-wrapping
    across repeated hot-updates or upgrades from legacy `_is_trimarr_patched`-only wrappers.
    """
    cur = getattr(target_obj, attr_name)
    if not hasattr(target_obj, orig_attr_name):
        setattr(target_obj, orig_attr_name, cur)
        return cur, cur

    true_orig = getattr(target_obj, orig_attr_name)
    if cur is true_orig:
        return true_orig, true_orig

    if getattr(cur, "_is_trimarr_patched", False):
        return getattr(cur, "_trimarr_prev_fn", true_orig), true_orig

    return cur, true_orig


def _stamp_wrapper(wrapper, token, prev_fn):
    wrapper._is_trimarr_patched = True
    wrapper._trimarr_hook_token = token
    wrapper._trimarr_prev_fn = prev_fn
    return wrapper


def _restore_if_owned(
    target_obj, attr_name: str, orig_attr_name: str, token, *, fallback_orig=None
) -> bool:
    cur = getattr(target_obj, attr_name, None)
    if cur is None or getattr(cur, "_trimarr_hook_token", None) is not token:
        return False

    prev = getattr(cur, "_trimarr_prev_fn", None)
    if prev is None:
        prev = getattr(target_obj, orig_attr_name, None)
    if prev is None:
        prev = fallback_orig
    if prev is None:
        return False

    setattr(target_obj, attr_name, prev)
    return True


def _unhook_for_token(token) -> int:
    """
    Restore every Dispatcharr attribute whose current wrapper matches `token`.
    Never imports unloaded modules and never queries/closes DB connections.
    """
    restored = 0

    qs_mod = sys.modules.get("django.db.models.query")
    if qs_mod is not None and hasattr(qs_mod, "QuerySet"):
        if _restore_if_owned(qs_mod.QuerySet, "__iter__", "_trimarr_orig_iter", token):
            restored += 1

    channels_mod = sys.modules.get("apps.channels.models")
    if channels_mod is not None:
        Channel = getattr(channels_mod, "Channel", None)
        if Channel is not None and _restore_if_owned(
            Channel, "get_stream", "_trimarr_orig_get_stream", token
        ):
            restored += 1
        Stream = getattr(channels_mod, "Stream", None)
        if Stream is not None and _restore_if_owned(
            Stream, "get_stream", "_trimarr_orig_get_stream", token
        ):
            restored += 1

    url_utils = sys.modules.get("apps.proxy.live_proxy.url_utils")
    if url_utils is not None:
        for fn_name in (
            "pick_stream_m3u_profile_id",
            "get_stream_info_for_switch",
            "get_alternate_streams",
        ):
            orig_attr = f"_trimarr_orig_{fn_name}"
            if _restore_if_owned(url_utils, fn_name, orig_attr, token):
                restored += 1

    for mod_path, fn_names in _LIVE_PROXY_CONSUMER_BINDINGS:
        mod = sys.modules.get(mod_path)
        if mod is None:
            continue
        for fn_name in fn_names:
            orig_attr = f"_trimarr_orig_{fn_name}"
            fallback = (
                getattr(url_utils, orig_attr, None) if url_utils is not None else None
            )
            if _restore_if_owned(mod, fn_name, orig_attr, token, fallback_orig=fallback):
                restored += 1

    vod_views = sys.modules.get("apps.proxy.vod_proxy.views")
    if vod_views is not None and _restore_if_owned(
        vod_views, "_get_m3u_profile", "_trimarr_orig_get_m3u_profile", token
    ):
        restored += 1

    ts_views = sys.modules.get("apps.timeshift.views")
    if ts_views is not None and _restore_if_owned(
        ts_views,
        "_prepare_catchup_stream_attempt",
        "_trimarr_orig_prepare_catchup_stream_attempt",
        token,
    ):
        restored += 1

    m3u_utils = sys.modules.get("apps.m3u.utils")
    if m3u_utils is not None and _restore_if_owned(
        m3u_utils,
        "get_allowed_m3u_profiles",
        "_trimarr_orig_get_allowed_m3u_profiles",
        token,
    ):
        restored += 1

    return restored


def _finalize_plugin_hooks(token, stop_state: dict) -> None:
    """
    Automatic cleanup invoked via weakref.finalize when a Plugin instance is garbage-collected
    (e.g. sibling workers unloading a disabled/deleted/replaced plugin without calling stop()).
    """
    global _ACTIVE_PLUGIN_REF
    restored = _unhook_for_token(token)
    if _ACTIVE_PLUGIN_REF is not None and _ACTIVE_PLUGIN_REF() is None:
        _ACTIVE_PLUGIN_REF = None
    if restored > 0:
        lvl = str(stop_state.get("log_level", "standard") or "standard").strip().lower()
        if lvl not in VALID_LOG_LEVELS:
            lvl = "standard"
        if lvl in ("standard", "verbose"):
            logger.info("[Trimarr] Plugin unloaded on worker; restored %d hook(s).", restored)
        else:
            logger.debug("[Trimarr] Plugin unloaded on worker; restored %d hook(s).", restored)


def _reorder_profiles_for_default_walk(
    profiles_iterable,
    source: str = "live",
    *,
    _config=_UNSET,
    _db_available=None,
    _preferred_profile_id=_UNSET,
    _plugin=None,
) -> list:
    """
    Reorders an iterable of M3UAccountProfile instances for Dispatcharr callers that execute:
        default_profile = next((obj for obj in m3u_profiles if obj.is_default), None)
        profiles = [default_profile] + [obj for obj in m3u_profiles if not obj.is_default]

    By sorting active profiles in least-connections order and setting `is_default = True`
    on a shallow copy of the first (least-used) active profile and `is_default = False`
    on shallow copies of the remaining profiles, Dispatcharr's own list comprehension
    produces the exact least-connections walk order without mutating ORM cache instances.
    """
    items = list(profiles_iterable)
    plugin = _plugin if _plugin is not None else _get_active_plugin()
    if len(items) == 0 or not hasattr(items[0], "is_default") or plugin is None:
        return items

    if _config is _UNSET or _db_available is None:
        config, db_available = plugin._lookup_plugin_config()
    else:
        config = _config
        db_available = bool(_db_available)

    if not plugin.is_enabled(_config=config, _db_available=db_available):
        return items

    if len(items) == 1:
        plugin._log_detail(
            "[%s] %s: only 1 profile (%s), passthrough.",
            source,
            plugin._describe_account(None, items),
            plugin._profile_label(items[0]),
            log_level=plugin._get_log_level(_config=config),
        )
        return items

    preferred_pid = (
        _current_preferred_profile_id()
        if _preferred_profile_id is _UNSET
        else _preferred_profile_id
    )
    with _pause_selection_context():
        active_items = [p for p in items if getattr(p, "is_active", True)]
        inactive_items = [p for p in items if not getattr(p, "is_active", True)]

        # Dispatcharr requires an active default profile on the account; if none exists,
        # preserve that condition so callers still detect `default_profile is None`.
        has_active_default = any(getattr(p, "is_default", False) for p in active_items)
        if not has_active_default or not active_items:
            plugin._log_detail(
                "[%s] %s: no active default profile found (%d active), passthrough.",
                source,
                plugin._describe_account(None, items),
                len(active_items),
                log_level=plugin._get_log_level(_config=config),
            )
            return items

        redis_client = plugin._get_redis_client()
        if redis_client is None:
            plugin._log_warning(
                "[%s] %s: Redis unavailable, falling back to default linear order.",
                source,
                plugin._describe_account(None, items),
            )
            return items

        try:
            load_snapshot = plugin._snapshot_profile_loads(active_items, redis_client)
            sorted_active = plugin.sort_profiles_least_used(
                active_items,
                redis_client,
                _config=config,
                _load_snapshot=load_snapshot,
            )
            if preferred_pid is not None:
                for idx, prof in enumerate(sorted_active):
                    if getattr(prof, "id", None) == preferred_pid:
                        _prof_c, _cred_c, _eff, has_cap = plugin._get_snapshot_entry(
                            prof, load_snapshot, redis_client
                        )
                        if has_cap:
                            if idx > 0:
                                sorted_active.insert(0, sorted_active.pop(idx))
                        break
            plugin._log_selection_decision(
                source=source,
                candidates_before=active_items,
                sorted_active=sorted_active,
                chosen_profile=sorted_active[0],
                redis_client=redis_client,
                _config=config,
                _load_snapshot=load_snapshot,
            )
        except Exception as exc:
            plugin._log_warning(
                "[%s] %s: Redis read error (%s), falling back to default linear order.",
                source,
                plugin._describe_account(None, items),
                exc,
            )
            return items

        result = []
        for idx, prof in enumerate(sorted_active):
            prof_copy = copy.copy(prof)
            prof_copy._trimarr_orig_is_default = getattr(prof, "is_default", False)
            prof_copy.is_default = idx == 0
            result.append(prof_copy)

        for prof in inactive_items:
            prof_copy = copy.copy(prof)
            prof_copy._trimarr_orig_is_default = getattr(prof, "is_default", False)
            prof_copy.is_default = False
            result.append(prof_copy)

        return result


class Plugin:
    name = "Trimarr"
    version = "1.2.2"
    description = (
        "Load-balances provider connections across all active M3U account profiles "
        "using least-connections selection instead of linear failover."
    )
    author = "bruor"
    help_url = "https://github.com/bruor/trimarr"

    fields = [
        {
            "id": "enabled",
            "label": "Enable Trimarr Load Balancer",
            "type": "boolean",
            "default": True,
            "help_text": "Master switch to enable least-connections load balancing across M3U account profiles instead of Dispatcharr's default linear failover.",
            "description": "Master switch to enable least-connections load balancing across M3U account profiles instead of Dispatcharr's default linear failover.",
        },
        {
            "id": "tie_breaker",
            "label": "Tie-Breaker Strategy",
            "type": "select",
            "default": "default_first",
            "options": [
                {
                    "value": "default_first",
                    "label": "Default Profile First (Deterministic)",
                },
                {
                    "value": "utilization",
                    "label": "Lowest Capacity Utilization Ratio (%)",
                },
                {
                    "value": "random",
                    "label": "Random (Even Wear Across Tied Profiles)",
                },
            ],
            "help_text": "How Trimarr breaks ties when multiple active profiles on a provider have the exact same lowest number of active connections.",
            "description": "How Trimarr breaks ties when multiple active profiles on a provider have the exact same lowest number of active connections.",
        },
        {
            "id": "log_level",
            "label": "Logging Level",
            "type": "select",
            "default": "standard",
            "options": [
                {
                    "value": "standard",
                    "label": "Standard (Overrides, Lifecycle & Warnings)",
                },
                {
                    "value": "verbose",
                    "label": "Verbose (All Evaluations, Stickiness & Overrides)",
                },
                {
                    "value": "errors",
                    "label": "Errors Only (Warnings & Failures)",
                },
            ],
            "help_text": "Controls what Trimarr writes to Dispatcharr's logs. Standard logs whenever Trimarr overrides the default profile order plus lifecycle and warning events; Verbose logs every profile evaluation.",
            "description": "Controls what Trimarr writes to Dispatcharr's logs. Standard logs whenever Trimarr overrides the default profile order plus lifecycle and warning events; Verbose logs every profile evaluation.",
        },
    ]

    actions = [
        {
            "id": "status_check",
            "label": "Check Hook Status",
            "description": "Verify Trimarr load balancer status, active settings, and runtime hook state across Dispatcharr modules.",
            "button_label": "Check Status",
            "button_variant": "filled",
            "button_color": "blue",
        },
        {
            "id": "inspect_profiles",
            "label": "Inspect Profile Load",
            "description": "View live Redis connection counts across all active M3U accounts and profiles and see which profile will be selected next.",
            "button_label": "Inspect Load",
            "button_variant": "outline",
            "button_color": "green",
        },
    ]

    def __init__(self):
        global _ACTIVE_PLUGIN_REF
        self._hook_token = object()
        self._stop_state = {"log_level": "standard"}
        self._cached_settings = {}
        try:
            self._folder_key = (
                os.path.basename(os.path.dirname(os.path.abspath(__file__)))
                .replace(" ", "_")
                .lower()
            )
        except Exception:
            self._folder_key = ""
        _ACTIVE_PLUGIN_REF = weakref.ref(self)
        self._inject_hooks()
        self._finalizer = weakref.finalize(
            self, _finalize_plugin_hooks, self._hook_token, self._stop_state
        )
        self._finalizer.atexit = False
        hook_states = self._get_hook_states()
        hook_summary = ", ".join(
            f"{k}={'ok' if v else 'missing'}" for k, v in hook_states.items()
        )
        missing = [k for k, v in hook_states.items() if not v]
        config = self._get_plugin_config()
        tie_breaker = self.get_setting("tie_breaker", "default_first", _config=config)
        log_level = self._get_log_level(_config=config)
        self._stop_state["log_level"] = log_level
        self._log_lifecycle(
            "Plugin v%s initialized (tie_breaker=%s, log_level=%s, hooks=[%s]).",
            self.version,
            tie_breaker,
            log_level,
            hook_summary,
            log_level=log_level,
        )
        if missing:
            self._log_warning(
                "Some Dispatcharr hook targets were not found during initialization: %s",
                ", ".join(missing),
            )

    @staticmethod
    def _import_module(module_path: str):
        """Import a module via importlib so Python's import lock waits for in-flight initialization."""
        try:
            return importlib.import_module(module_path)
        except ImportError:
            return None

    @staticmethod
    def _get_redis_client():
        try:
            from core.utils import RedisClient

            return RedisClient.get_client()
        except Exception:
            return None

    def _lookup_plugin_config(self) -> Tuple[Optional[object], bool]:
        """
        Look up the persisted PluginConfig row from Dispatcharr's database.
        Returns `(config, db_available)`:
          - `(config, True)` when `apps.plugins.models.PluginConfig` was queried cleanly
            (`config` may be `None` if the plugin row was deleted in another worker).
          - `(None, False)` when the Django model is unavailable or the query failed
            (e.g., standalone test harness without `apps.plugins.models`).
        Always pauses `_SELECTION_CTX` so querying PluginConfig never triggers `patched_iter`.
        """
        with _pause_selection_context():
            try:
                from apps.plugins.models import PluginConfig
            except ImportError:
                return None, False

            try:
                if __name__.startswith("_dispatcharr_plugin_"):
                    runtime_key = __name__[len("_dispatcharr_plugin_") :].split(".", 1)[0]
                    config = PluginConfig.objects.filter(key=runtime_key).first()
                    if config is not None:
                        return config, True

                if __name__.startswith("plugins."):
                    runtime_key = __name__.split(".", 1)[1]
                    config = PluginConfig.objects.filter(key=runtime_key).first()
                    if config is not None:
                        return config, True

                if getattr(self, "_folder_key", ""):
                    config = PluginConfig.objects.filter(key=self._folder_key).first()
                    if config is not None:
                        return config, True

                config = PluginConfig.objects.filter(key__iexact="trimarr").first()
                if config is not None:
                    return config, True

                return PluginConfig.objects.filter(name__iexact="trimarr").first(), True
            except Exception:
                return None, False

    def _get_plugin_config(self):
        config, _db_available = self._lookup_plugin_config()
        return config

    def get_setting(self, key: str, default=None, _config=None):
        """
        Retrieves a plugin setting.
        Always queries Dispatcharr's persisted PluginConfig first so settings updates
        made in the UI take effect immediately across all uWSGI worker processes.
        Falls back to in-memory `_cached_settings` and then `DEFAULT_SETTINGS`.
        """
        config = _config if _config is not None else self._get_plugin_config()
        if config is not None and isinstance(config.settings, dict):
            val = config.settings.get(key)
            if val is not None:
                return val

        if key in self._cached_settings:
            return self._cached_settings[key]

        return DEFAULT_SETTINGS.get(key, default)

    def is_enabled(self, _config=None, _db_available=None) -> bool:
        """
        Returns True if the plugin is active both in Dispatcharr's DB model and in plugin settings.
        Fails closed when `PluginConfig` is queryable and absent (e.g., deleted in another worker).
        """
        if _config is None and _db_available is None:
            config, db_available = self._lookup_plugin_config()
        else:
            config = _config
            db_available = bool(_db_available)

        if db_available and config is None:
            return False
        if config is not None and not config.enabled:
            return False

        val = self.get_setting("enabled", True, _config=config)
        if isinstance(val, bool):
            return val
        if isinstance(val, str):
            return val.lower() in ("true", "1", "yes")
        return bool(val)

    def _get_log_level(self, _config=None) -> str:
        val = str(self.get_setting("log_level", "standard", _config=_config) or "standard").strip().lower()
        resolved = val if val in VALID_LOG_LEVELS else "standard"
        stop_state = getattr(self, "_stop_state", None)
        if isinstance(stop_state, dict):
            stop_state["log_level"] = resolved
        return resolved

    def _log_lifecycle(self, msg: str, *args, log_level: Optional[str] = None, act_logger=None):
        lvl = log_level or self._get_log_level()
        target_logger = act_logger or logger
        if lvl in ("standard", "verbose"):
            target_logger.info(f"[Trimarr] {msg}", *args)
        else:
            target_logger.debug(f"[Trimarr] {msg}", *args)

    def _log_detail(self, msg: str, *args, log_level: Optional[str] = None, act_logger=None):
        lvl = log_level or self._get_log_level()
        target_logger = act_logger or logger
        if lvl == "verbose":
            target_logger.info(f"[Trimarr] {msg}", *args)
        else:
            target_logger.debug(f"[Trimarr] {msg}", *args)

    def _log_warning(self, msg: str, *args, act_logger=None):
        (act_logger or logger).warning(f"[Trimarr] {msg}", *args)

    @staticmethod
    def _profile_label(profile) -> str:
        name = getattr(profile, "name", None)
        pid = getattr(profile, "id", None)
        if name:
            return f"'{name}' (id={pid})"
        return f"profile (id={pid})"

    @staticmethod
    def _describe_account(account, profiles=()) -> str:
        acct = account
        if acct is None and profiles:
            first = profiles[0]
            acct = first.__dict__.get("m3u_account")
            if acct is None and hasattr(first, "_state"):
                acct = getattr(first._state, "fields_cache", {}).get("m3u_account")
        if acct is not None:
            name = getattr(acct, "name", None)
            aid = getattr(acct, "id", None)
            return f"Account '{name}' (id={aid})" if name else f"Account (id={aid})"
        if profiles:
            aid = getattr(profiles[0], "m3u_account_id", None)
            if aid is not None:
                return f"Account (id={aid})"
        return "Account"

    @staticmethod
    def _profile_snapshot_key(profile):
        pid = getattr(profile, "id", None)
        return pid if pid is not None else id(profile)

    def _read_profile_pool_counts(self, profile, redis_client=None) -> Tuple[int, int, int, bool]:
        """
        Returns `(prof_count, cred_count, effective_count, has_capacity)` for a profile.
        Reads per-profile and ServerGroup credential counters once per profile to avoid
        redundant Redis round-trips and repeated credential-transform logging.
        """
        if redis_client is None:
            redis_client = self._get_redis_client()

        max_streams = getattr(profile, "max_streams", 0) or 0
        if redis_client is None:
            return 0, 0, 0, True

        conn_pool = self._import_module("apps.m3u.connection_pool")
        if conn_pool is not None:
            has_pool_helpers = hasattr(
                conn_pool, "get_enforced_server_group_for_profile"
            ) and hasattr(conn_pool, "_credential_counter_key")
            if has_pool_helpers:
                if hasattr(conn_pool, "profile_connections_key"):
                    prof_key = conn_pool.profile_connections_key(profile.id)
                    try:
                        prof_count = int(redis_client.get(prof_key) or 0)
                    except Exception as exc:
                        raise _RedisReadError(str(exc)) from exc
                else:
                    try:
                        prof_count = int(
                            conn_pool.get_profile_connection_count(profile, redis_client) or 0
                        )
                    except Exception as exc:
                        raise _RedisReadError(str(exc)) from exc

                group = conn_pool.get_enforced_server_group_for_profile(profile)
                if group is None:
                    cred_count = 0
                    cred_has_cap = True
                else:
                    cred_key = conn_pool._credential_counter_key(profile, group)
                    if not cred_key:
                        cred_count = 0
                        cred_has_cap = max_streams == 0
                    else:
                        try:
                            cred_count = int(redis_client.get(cred_key) or 0)
                        except Exception as exc:
                            raise _RedisReadError(str(exc)) from exc
                        cred_has_cap = True if max_streams == 0 else (cred_count < max_streams)

                has_cap = True if max_streams == 0 else (prof_count < max_streams and cred_has_cap)
                return prof_count, cred_count, max(prof_count, cred_count), has_cap

            try:
                prof_count = int(conn_pool.get_profile_connection_count(profile, redis_client) or 0)
            except Exception as exc:
                try:
                    prof_count = int(redis_client.get(f"profile_connections:{profile.id}") or 0)
                except Exception as redis_exc:
                    raise _RedisReadError(str(redis_exc)) from exc

            try:
                cred_count = int(conn_pool.get_credential_connection_count(profile, redis_client) or 0)
            except Exception:
                cred_count = 0

            try:
                has_cap = bool(conn_pool.pool_has_capacity_for_profile(profile, redis_client))
            except Exception:
                has_cap = True if max_streams == 0 else (max(prof_count, cred_count) < max_streams)

            return prof_count, cred_count, max(prof_count, cred_count), has_cap

        # Fallback if connection_pool module is unavailable
        try:
            prof_count = int(redis_client.get(f"profile_connections:{profile.id}") or 0)
        except Exception as exc:
            raise _RedisReadError(str(exc)) from exc
        has_cap = True if max_streams == 0 else (prof_count < max_streams)
        return prof_count, 0, prof_count, has_cap

    def _snapshot_profile_loads(self, profiles: Iterable, redis_client) -> dict:
        """Read `(prof_count, cred_count, effective_count, has_cap)` once per profile."""
        snapshot = {}
        for prof in profiles:
            key = self._profile_snapshot_key(prof)
            if key not in snapshot:
                snapshot[key] = self._read_profile_pool_counts(prof, redis_client)
        return snapshot

    def _get_snapshot_entry(
        self, profile, load_snapshot: Optional[dict], redis_client=None
    ) -> Tuple[int, int, int, bool]:
        if load_snapshot is not None:
            key = self._profile_snapshot_key(profile)
            if key in load_snapshot:
                return load_snapshot[key]
        return self._read_profile_pool_counts(profile, redis_client)

    def get_profile_load_info(self, profile, redis_client=None) -> Tuple[int, bool]:
        """
        Returns `(effective_connections, has_capacity)` for an M3UAccountProfile.
        Accounts for both the per-profile Redis counter (`profile_connections:{id}`)
        and any shared ServerGroup credential counter (`server_group_connections:{group}:{fp}`).
        """
        _prof_count, _cred_count, effective_count, has_cap = self._read_profile_pool_counts(
            profile, redis_client
        )
        return effective_count, has_cap

    def _format_profile_load(
        self, profile, redis_client=None, *, _load_snapshot: Optional[dict] = None
    ) -> str:
        prof_count, cred_count, effective_count, _has_cap = self._get_snapshot_entry(
            profile, _load_snapshot, redis_client
        )
        max_streams = getattr(profile, "max_streams", 0) or 0
        max_label = "inf" if max_streams == 0 else str(max_streams)
        orig_default = getattr(
            profile, "_trimarr_orig_is_default", getattr(profile, "is_default", False)
        )
        star = "*" if orig_default else ""
        name = getattr(profile, "name", None) or f"id={getattr(profile, 'id', None)}"
        if cred_count > prof_count:
            return f"{name}{star}({effective_count}/{max_label}, local={prof_count}, group={cred_count})"
        return f"{name}{star}({effective_count}/{max_label})"

    def _log_selection_decision(
        self,
        *,
        source: str,
        candidates_before: List,
        sorted_active: List,
        chosen_profile=None,
        account=None,
        redis_client=None,
        extra_note: Optional[str] = None,
        all_at_capacity: Optional[bool] = None,
        _config=_UNSET,
        _load_snapshot: Optional[dict] = None,
    ) -> None:
        config = self._get_plugin_config() if _config is _UNSET else _config
        lvl = self._get_log_level(_config=config)
        if lvl == "errors" and not logger.isEnabledFor(logging.DEBUG):
            return
        if not candidates_before or not sorted_active:
            return

        snapshot = _load_snapshot
        if snapshot is None and redis_client is not None:
            snapshot = self._snapshot_profile_loads(sorted_active, redis_client)

        if all_at_capacity is None:
            all_at_capacity = not any(
                self._get_snapshot_entry(p, snapshot, redis_client)[3] for p in sorted_active
            )

        chosen = chosen_profile or sorted_active[0]
        default_profile = next(
            (
                p
                for p in candidates_before
                if getattr(p, "_trimarr_orig_is_default", getattr(p, "is_default", False))
            ),
            candidates_before[0],
        )
        is_override = getattr(chosen, "id", None) != getattr(default_profile, "id", None)

        # In standard mode, emit INFO for actual overrides (with capacity);
        # keep all-at-capacity retries and kept-default checks at verbose/DEBUG.
        emit_info = (is_override and not all_at_capacity and lvl in ("standard", "verbose")) or (
            lvl == "verbose"
        )
        if not emit_info and not logger.isEnabledFor(logging.DEBUG):
            return

        tie_breaker = str(
            self.get_setting("tie_breaker", "default_first", _config=config) or "default_first"
        ).strip().lower()
        acct_label = self._describe_account(account, sorted_active)
        order_str = ", ".join(
            self._format_profile_load(p, redis_client, _load_snapshot=snapshot)
            for p in sorted_active
        )
        chosen_load = self._format_profile_load(
            chosen, redis_client, _load_snapshot=snapshot
        )
        def_load = self._format_profile_load(
            default_profile, redis_client, _load_snapshot=snapshot
        )

        if all_at_capacity:
            action_desc = f"all profiles at capacity; candidate={chosen_load} vs default={def_load}"
        elif is_override:
            action_desc = (
                f"OVERRIDE default {self._profile_label(default_profile)} [{def_load}] "
                f"-> selected {self._profile_label(chosen)} [{chosen_load}]"
            )
        else:
            action_desc = f"kept default {self._profile_label(chosen)} [{chosen_load}]"

        extras = [f"tie_breaker={tie_breaker}"]
        if extra_note:
            extras.append(extra_note)
        extras.append(f"order: {order_str}")

        msg = "[Trimarr] [%s] %s: %s [%s]"
        args = (source, acct_label, action_desc, "; ".join(extras))
        if emit_info:
            logger.info(msg, *args)
        else:
            logger.debug(msg, *args)

    def sort_profiles_least_used(
        self,
        profiles: Iterable,
        redis_client=None,
        *,
        _config=_UNSET,
        _load_snapshot: Optional[dict] = None,
    ) -> List:
        """
        Sorts candidate M3UAccountProfile objects so that:
        1. Profiles with available capacity come before profiles at capacity.
        2. Profiles with fewer active connections come first (least-connections load balancing).
        3. Ties are broken according to the configured `tie_breaker` setting:
           - `default_first`: Default profile first, then ascending profile ID.
           - `utilization`: Lowest `active / max_streams` ratio first, then default profile, then ID.
           - `random`: Random order among tied profiles.
        """
        profile_list = list(profiles)
        if len(profile_list) <= 1:
            return profile_list

        if redis_client is None:
            redis_client = self._get_redis_client()
        if redis_client is None:
            return profile_list

        config = self._get_plugin_config() if _config is _UNSET else _config
        snapshot = (
            _load_snapshot
            if _load_snapshot is not None
            else self._snapshot_profile_loads(profile_list, redis_client)
        )
        tie_breaker = str(
            self.get_setting("tie_breaker", "default_first", _config=config) or "default_first"
        ).strip().lower()

        def sort_key(prof):
            _prof_c, _cred_c, effective_count, has_capacity = self._get_snapshot_entry(
                prof, snapshot, redis_client
            )
            orig_default = getattr(
                prof, "_trimarr_orig_is_default", getattr(prof, "is_default", False)
            )
            prof_id = getattr(prof, "id", 0) or 0
            max_streams = getattr(prof, "max_streams", 0) or 0

            if tie_breaker == "random":
                return (not has_capacity, effective_count, random.random(), prof_id)
            if tie_breaker == "utilization":
                utilization = (effective_count / max_streams) if max_streams > 0 else 0.0
                return (not has_capacity, effective_count, utilization, not orig_default, prof_id)
            # default_first
            return (not has_capacity, effective_count, not orig_default, prof_id)

        return sorted(profile_list, key=sort_key)

    def _inject_hooks(self):
        """
        Installs runtime wrappers across Dispatcharr's profile selection modules.
        """
        self._hook_queryset_iter()
        self._hook_channels_models()
        self._hook_live_proxy_url_utils()
        self._hook_vod_proxy_views()
        self._hook_timeshift_views()
        self._hook_m3u_utils()

    def _hook_queryset_iter(self):
        qs_mod = self._import_module("django.db.models.query")
        if qs_mod is None or not hasattr(qs_mod, "QuerySet"):
            return

        QuerySet = qs_mod.QuerySet
        base_iter, _orig_iter = _resolve_hook_base(QuerySet, "__iter__", "_trimarr_orig_iter")

        @wraps(base_iter)
        def patched_iter(qs_self):
            # Fast-path checks MUST NOT trigger any database queries (such as is_enabled()),
            # because Django's `.first()` / `.exists()` / QuerySet evaluation itself calls
            # `QuerySet.__iter__`, which would cause infinite recursion if `_in_selection_context()`
            # is active.
            if not _in_selection_context():
                return base_iter(qs_self)

            plugin = _get_active_plugin()
            if plugin is None:
                return base_iter(qs_self)

            model = getattr(qs_self, "model", None)
            model_name = getattr(model, "__name__", "")
            if model_name != "M3UAccountProfile":
                return base_iter(qs_self)

            selection_source = _current_selection_source()
            preferred_pid = _current_preferred_profile_id()
            with _pause_selection_context():
                # Cache the reordered list on this specific QuerySet instance so two back-to-back
                # iterations of `m3u_profiles` (finding `default_profile` then `[not is_default]`)
                # always see the exact same order, even when `tie_breaker="random"` is active,
                # without re-querying PluginConfig on the second pass.
                cached = getattr(qs_self, "_trimarr_reordered_cache", None)
                if cached is not None:
                    return iter(cached)

                config, db_available = plugin._lookup_plugin_config()
                if not plugin.is_enabled(_config=config, _db_available=db_available):
                    return base_iter(qs_self)

                raw_items = list(base_iter(qs_self))
                try:
                    reordered = _reorder_profiles_for_default_walk(
                        raw_items,
                        source=selection_source,
                        _config=config,
                        _db_available=db_available,
                        _preferred_profile_id=preferred_pid,
                        _plugin=plugin,
                    )
                except Exception as exc:
                    plugin._log_warning(
                        "[%s] Error reordering M3U profiles in QuerySet.__iter__, keeping default order: %s",
                        selection_source,
                        exc,
                    )
                    reordered = raw_items
                try:
                    qs_self._trimarr_reordered_cache = reordered
                except Exception:
                    pass
                return iter(reordered)

        QuerySet.__iter__ = _stamp_wrapper(patched_iter, self._hook_token, base_iter)

    def _hook_channels_models(self):
        channels_mod = self._import_module("apps.channels.models")
        if channels_mod is None:
            return

        # Hook Channel.get_stream
        Channel = getattr(channels_mod, "Channel", None)
        if Channel is not None and hasattr(Channel, "get_stream"):
            base_channel_get_stream, _orig_channel_get_stream = _resolve_hook_base(
                Channel, "get_stream", "_trimarr_orig_get_stream"
            )

            @wraps(base_channel_get_stream)
            def patched_channel_get_stream(channel_self, *args, **kwargs):
                plugin = _get_active_plugin()
                if plugin is None or not plugin.is_enabled():
                    return base_channel_get_stream(channel_self, *args, **kwargs)
                with _profile_selection_context(source="live:Channel.get_stream"):
                    return base_channel_get_stream(channel_self, *args, **kwargs)

            Channel.get_stream = _stamp_wrapper(
                patched_channel_get_stream, self._hook_token, base_channel_get_stream
            )

        # Hook Stream.get_stream
        Stream = getattr(channels_mod, "Stream", None)
        if Stream is not None and hasattr(Stream, "get_stream"):
            base_stream_get_stream, _orig_stream_get_stream = _resolve_hook_base(
                Stream, "get_stream", "_trimarr_orig_get_stream"
            )

            @wraps(base_stream_get_stream)
            def patched_stream_get_stream(
                stream_self, requester=None, preferred_profile_id=None, *args, **kwargs
            ):
                plugin = _get_active_plugin()
                if (
                    plugin is None
                    or not plugin.is_enabled()
                    or preferred_profile_id is not None
                ):
                    return base_stream_get_stream(
                        stream_self,
                        requester=requester,
                        preferred_profile_id=preferred_profile_id,
                        *args,
                        **kwargs,
                    )
                with _profile_selection_context(source="live:Stream.get_stream"):
                    return base_stream_get_stream(
                        stream_self,
                        requester=requester,
                        preferred_profile_id=preferred_profile_id,
                        *args,
                        **kwargs,
                    )

            Stream.get_stream = _stamp_wrapper(
                patched_stream_get_stream, self._hook_token, base_stream_get_stream
            )

    def _hook_live_proxy_url_utils(self):
        url_utils = self._import_module("apps.proxy.live_proxy.url_utils")
        if url_utils is None:
            return

        wrappers = {}
        orig_funcs = {}
        base_funcs = {}

        for fn_name in (
            "pick_stream_m3u_profile_id",
            "get_stream_info_for_switch",
            "get_alternate_streams",
        ):
            if not hasattr(url_utils, fn_name):
                continue
            orig_attr = f"_trimarr_orig_{fn_name}"
            base_fn, orig_fn = _resolve_hook_base(url_utils, fn_name, orig_attr)
            orig_funcs[fn_name] = orig_fn
            base_funcs[fn_name] = base_fn

            if fn_name == "get_alternate_streams":

                @wraps(base_fn)
                def wrapped_get_alternate_streams(*args, _fn=base_fn, **kwargs):
                    plugin = _get_active_plugin()
                    if plugin is None or not plugin.is_enabled():
                        return _fn(*args, **kwargs)
                    with _profile_selection_context(source="live:get_alternate_streams"):
                        result = _fn(*args, **kwargs)
                    channel_id = args[0] if len(args) >= 1 else kwargs.get("channel_id")
                    _record_alt_profile_hints(channel_id, result)
                    return result

                wrapped = wrapped_get_alternate_streams
            elif fn_name == "get_stream_info_for_switch":

                @wraps(base_fn)
                def wrapped_get_stream_info_for_switch(*args, _fn=base_fn, **kwargs):
                    plugin = _get_active_plugin()
                    if plugin is None or not plugin.is_enabled():
                        return _fn(*args, **kwargs)
                    channel_id = args[0] if len(args) >= 1 else kwargs.get("channel_id")
                    target_stream_id = (
                        args[1] if len(args) >= 2 else kwargs.get("target_stream_id")
                    )
                    target_profile_id = (
                        args[2] if len(args) >= 3 else kwargs.get("target_profile_id")
                    )
                    hint_pid = None
                    if target_stream_id is not None and target_profile_id is None:
                        hint_pid = _lookup_alt_profile_hint(channel_id, target_stream_id)
                    with _profile_selection_context(
                        source="live:get_stream_info_for_switch",
                        preferred_profile_id=hint_pid,
                    ):
                        return _fn(*args, **kwargs)

                wrapped = wrapped_get_stream_info_for_switch
            elif fn_name == "pick_stream_m3u_profile_id":

                @wraps(base_fn)
                def wrapped_pick_stream_m3u_profile_id(
                    stream, allowed_m3u_profiles=None, *args, _fn=base_fn, **kwargs
                ):
                    plugin = _get_active_plugin()
                    if plugin is None or not plugin.is_enabled():
                        return _fn(stream, allowed_m3u_profiles, *args, **kwargs)
                    account = getattr(stream, "m3u_account", None) if stream else None
                    if (
                        account is not None
                        and getattr(account, "is_active", False)
                        and hasattr(stream, "_scoped_preview_assignment_is_reusable")
                    ):
                        redis_client = plugin._get_redis_client()
                        if redis_client is not None:
                            try:
                                if allowed_m3u_profiles is not None:
                                    preview_candidates = [
                                        p
                                        for p in allowed_m3u_profiles.get(account.id, [])
                                        if getattr(p, "is_active", True)
                                    ]
                                else:
                                    with _pause_selection_context():
                                        m3u_profiles = list(
                                            account.profiles.filter(is_active=True)
                                        )
                                    default_profile = next(
                                        (
                                            p
                                            for p in m3u_profiles
                                            if getattr(p, "is_default", False)
                                        ),
                                        None,
                                    )
                                    preview_candidates = (
                                        m3u_profiles if default_profile is not None else []
                                    )
                                for prof in preview_candidates:
                                    scoped_key = f"stream_profile:{stream.id}:p{prof.id}"
                                    if redis_client.get(
                                        scoped_key
                                    ) and stream._scoped_preview_assignment_is_reusable(
                                        redis_client, prof.id
                                    ):
                                        plugin._log_detail(
                                            "[live:pick_stream_m3u_profile_id] %s: reusing active preview on %s.",
                                            plugin._describe_account(
                                                account, preview_candidates
                                            ),
                                            plugin._profile_label(prof),
                                        )
                                        return prof.id
                            except Exception:
                                pass
                    with _profile_selection_context(
                        source="live:pick_stream_m3u_profile_id"
                    ):
                        return _fn(stream, allowed_m3u_profiles, *args, **kwargs)

                wrapped = wrapped_pick_stream_m3u_profile_id
            else:

                def _make_wrapper(name, fn):
                    src = f"live:{name}"

                    @wraps(fn)
                    def wrapped_fn(*args, **kwargs):
                        plugin = _get_active_plugin()
                        if plugin is None or not plugin.is_enabled():
                            return fn(*args, **kwargs)
                        with _profile_selection_context(source=src):
                            return fn(*args, **kwargs)

                    return wrapped_fn

                wrapped = _make_wrapper(fn_name, base_fn)

            _stamp_wrapper(wrapped, self._hook_token, base_fn)
            wrappers[fn_name] = wrapped
            setattr(url_utils, fn_name, wrapped)

        # Rebind direct `from ..url_utils import ...` references in already-loaded consumers.
        for mod_path, fn_names in _LIVE_PROXY_CONSUMER_BINDINGS:
            mod = sys.modules.get(mod_path)
            if mod is None:
                continue
            for fn_name in fn_names:
                if fn_name not in wrappers or not hasattr(mod, fn_name):
                    continue
                cur = getattr(mod, fn_name)
                orig_fn = orig_funcs[fn_name]
                base_fn = base_funcs[fn_name]
                if (
                    cur is orig_fn
                    or cur is base_fn
                    or getattr(cur, "_is_trimarr_patched", False)
                ):
                    orig_attr = f"_trimarr_orig_{fn_name}"
                    if not hasattr(mod, orig_attr):
                        setattr(mod, orig_attr, orig_fn)
                    setattr(mod, fn_name, wrappers[fn_name])

    def _hook_vod_proxy_views(self):
        vod_views = self._import_module("apps.proxy.vod_proxy.views")
        if vod_views is None or not hasattr(vod_views, "_get_m3u_profile"):
            return

        base_get_m3u_profile, _orig_get_m3u_profile = _resolve_hook_base(
            vod_views, "_get_m3u_profile", "_trimarr_orig_get_m3u_profile"
        )

        @wraps(base_get_m3u_profile)
        def patched_get_m3u_profile(
            m3u_account, profile_id, session_id=None, restrict_to_profile_ids=None
        ):
            plugin = _get_active_plugin()
            if (
                plugin is None
                or not plugin.is_enabled()
                or profile_id is not None
                or m3u_account is None
            ):
                return base_get_m3u_profile(
                    m3u_account,
                    profile_id,
                    session_id=session_id,
                    restrict_to_profile_ids=restrict_to_profile_ids,
                )

            redis_client = plugin._get_redis_client()
            if redis_client is None:
                plugin._log_warning(
                    "[vod] %s: Redis unavailable, falling back to Dispatcharr profile selection.",
                    plugin._describe_account(m3u_account),
                )
                return base_get_m3u_profile(
                    m3u_account,
                    profile_id,
                    session_id=session_id,
                    restrict_to_profile_ids=restrict_to_profile_ids,
                )

            try:
                M3UAccountProfile = getattr(vod_views, "M3UAccountProfile", None)
                if M3UAccountProfile is not None and hasattr(M3UAccountProfile, "objects"):
                    qs = M3UAccountProfile.objects.filter(
                        m3u_account=m3u_account, is_active=True
                    ).select_related("m3u_account__user_agent")
                    if restrict_to_profile_ids is not None:
                        qs = qs.filter(id__in=restrict_to_profile_ids)
                    candidates = list(qs)
                else:
                    candidates = [
                        p
                        for p in m3u_account.profiles.filter(is_active=True)
                        if restrict_to_profile_ids is None or p.id in restrict_to_profile_ids
                    ]

                # If session_id already has an active persistent VOD connection bound to an
                # active allowed candidate, delegate so HTTP Range requests stay sticky.
                if session_id:
                    try:
                        conn_data = redis_client.hgetall(
                            f"vod_persistent_connection:{session_id}"
                        )
                        sticky_pid = conn_data.get("m3u_profile_id") or conn_data.get(
                            b"m3u_profile_id"
                        )
                        if conn_data and sticky_pid:
                            if isinstance(sticky_pid, bytes):
                                sticky_pid = sticky_pid.decode("utf-8", errors="replace")
                            candidate_ids = {getattr(p, "id", None) for p in candidates}
                            try:
                                sticky_pid_int = int(sticky_pid)
                            except (TypeError, ValueError):
                                sticky_pid_int = None
                            if sticky_pid_int in candidate_ids:
                                plugin._log_detail(
                                    "[vod] %s: preserving sticky session '%s' on profile id=%s.",
                                    plugin._describe_account(m3u_account),
                                    session_id,
                                    sticky_pid_int,
                                )
                                return base_get_m3u_profile(
                                    m3u_account,
                                    profile_id,
                                    session_id=session_id,
                                    restrict_to_profile_ids=restrict_to_profile_ids,
                                )
                            plugin._log_detail(
                                "[vod] %s: sticky session '%s' profile id=%s unavailable/disallowed, reselecting least-used.",
                                plugin._describe_account(m3u_account),
                                session_id,
                                sticky_pid,
                            )
                    except Exception:
                        pass

                has_default = any(getattr(p, "is_default", False) for p in candidates)
                if not has_default and restrict_to_profile_ids is None:
                    # Match Dispatcharr's requirement that unrestricted accounts have a default profile
                    plugin._log_detail(
                        "[vod] %s: no active default profile found, passthrough.",
                        plugin._describe_account(m3u_account),
                    )
                    return base_get_m3u_profile(
                        m3u_account,
                        profile_id,
                        session_id=session_id,
                        restrict_to_profile_ids=restrict_to_profile_ids,
                    )

                config, _db_available = plugin._lookup_plugin_config()
                load_snapshot = plugin._snapshot_profile_loads(candidates, redis_client)
                sorted_candidates = plugin.sort_profiles_least_used(
                    candidates,
                    redis_client,
                    _config=config,
                    _load_snapshot=load_snapshot,
                )
                for candidate in sorted_candidates:
                    _prof_c, _cred_c, _count, has_cap = plugin._get_snapshot_entry(
                        candidate, load_snapshot, redis_client
                    )
                    if has_cap:
                        # Restrict strictly to this candidate so a capacity race returns None
                        # instead of falling through linearly to Dispatcharr's default_profile.
                        result = base_get_m3u_profile(
                            m3u_account,
                            candidate.id,
                            session_id=None,
                            restrict_to_profile_ids=[candidate.id],
                        )
                        if result and result[0]:
                            plugin._log_selection_decision(
                                source="vod",
                                candidates_before=candidates,
                                sorted_active=sorted_candidates,
                                chosen_profile=result[0],
                                account=m3u_account,
                                redis_client=redis_client,
                                extra_note=f"session={session_id}" if session_id else None,
                                all_at_capacity=False,
                                _config=config,
                                _load_snapshot=load_snapshot,
                            )
                            return result

                if sorted_candidates:
                    plugin._log_selection_decision(
                        source="vod",
                        candidates_before=candidates,
                        sorted_active=sorted_candidates,
                        chosen_profile=sorted_candidates[0],
                        account=m3u_account,
                        redis_client=redis_client,
                        extra_note=f"session={session_id}" if session_id else None,
                        all_at_capacity=True,
                        _config=config,
                        _load_snapshot=load_snapshot,
                    )
            except Exception as exc:
                plugin._log_warning(
                    "[vod] Error selecting least-used VOD profile, falling back: %s", exc
                )

            return base_get_m3u_profile(
                m3u_account,
                profile_id,
                session_id=session_id,
                restrict_to_profile_ids=restrict_to_profile_ids,
            )

        vod_views._get_m3u_profile = _stamp_wrapper(
            patched_get_m3u_profile, self._hook_token, base_get_m3u_profile
        )

    def _hook_timeshift_views(self):
        ts_views = self._import_module("apps.timeshift.views")
        if ts_views is None or not hasattr(ts_views, "_prepare_catchup_stream_attempt"):
            return

        base_prepare, _orig_prepare = _resolve_hook_base(
            ts_views,
            "_prepare_catchup_stream_attempt",
            "_trimarr_orig_prepare_catchup_stream_attempt",
        )

        @wraps(base_prepare)
        def patched_prepare_catchup_stream_attempt(
            catchup_stream, *, timestamp, redis_client, reserve=True, profile=None
        ):
            plugin = _get_active_plugin()
            if (
                plugin is None
                or not plugin.is_enabled()
                or profile is not None
                or redis_client is None
            ):
                return base_prepare(
                    catchup_stream,
                    timestamp=timestamp,
                    redis_client=redis_client,
                    reserve=reserve,
                    profile=profile,
                )

            m3u_account = getattr(catchup_stream, "m3u_account", None)
            if m3u_account is None or getattr(m3u_account, "account_type", None) != "XC":
                return base_prepare(
                    catchup_stream,
                    timestamp=timestamp,
                    redis_client=redis_client,
                    reserve=reserve,
                    profile=profile,
                )

            if (
                hasattr(catchup_stream, "custom_properties")
                and (catchup_stream.custom_properties or {}).get("stream_id") is None
            ):
                return base_prepare(
                    catchup_stream,
                    timestamp=timestamp,
                    redis_client=redis_client,
                    reserve=reserve,
                    profile=profile,
                )

            try:
                m3u_profiles = list(m3u_account.profiles.filter(is_active=True))
                default_profile = next(
                    (p for p in m3u_profiles if getattr(p, "is_default", False)), None
                )
                if default_profile is None:
                    plugin._log_detail(
                        "[timeshift] %s: no active default profile found, passthrough.",
                        plugin._describe_account(m3u_account),
                    )
                    return base_prepare(
                        catchup_stream,
                        timestamp=timestamp,
                        redis_client=redis_client,
                        reserve=reserve,
                        profile=profile,
                    )

                config, _db_available = plugin._lookup_plugin_config()
                load_snapshot = plugin._snapshot_profile_loads(m3u_profiles, redis_client)
                sorted_profiles = plugin.sort_profiles_least_used(
                    m3u_profiles,
                    redis_client,
                    _config=config,
                    _load_snapshot=load_snapshot,
                )
                any_capacity_blocked = False
                for candidate in sorted_profiles:
                    target, capacity_blocked = base_prepare(
                        catchup_stream,
                        timestamp=timestamp,
                        redis_client=redis_client,
                        reserve=reserve,
                        profile=candidate,
                    )
                    if target is not None:
                        if len(sorted_profiles) > 1:
                            plugin._log_selection_decision(
                                source="timeshift",
                                candidates_before=m3u_profiles,
                                sorted_active=sorted_profiles,
                                chosen_profile=candidate,
                                account=m3u_account,
                                redis_client=redis_client,
                                extra_note=f"timezone_profile={getattr(default_profile, 'name', '')}(id={default_profile.id})",
                                all_at_capacity=False,
                                _config=config,
                                _load_snapshot=load_snapshot,
                            )
                        return target, False
                    if capacity_blocked:
                        any_capacity_blocked = True

                if sorted_profiles:
                    plugin._log_selection_decision(
                        source="timeshift",
                        candidates_before=m3u_profiles,
                        sorted_active=sorted_profiles,
                        chosen_profile=sorted_profiles[0],
                        account=m3u_account,
                        redis_client=redis_client,
                        extra_note=f"timezone_profile={getattr(default_profile, 'name', '')}(id={default_profile.id})",
                        all_at_capacity=True,
                        _config=config,
                        _load_snapshot=load_snapshot,
                    )
                return None, any_capacity_blocked
            except Exception as exc:
                plugin._log_warning(
                    "[timeshift] Error in timeshift least-used profile walk, falling back: %s",
                    exc,
                )
                return base_prepare(
                    catchup_stream,
                    timestamp=timestamp,
                    redis_client=redis_client,
                    reserve=reserve,
                    profile=profile,
                )

        ts_views._prepare_catchup_stream_attempt = _stamp_wrapper(
            patched_prepare_catchup_stream_attempt, self._hook_token, base_prepare
        )

    def _hook_m3u_utils(self):
        m3u_utils = self._import_module("apps.m3u.utils")
        if m3u_utils is None or not hasattr(m3u_utils, "get_allowed_m3u_profiles"):
            return

        base_get_allowed, _orig_get_allowed = _resolve_hook_base(
            m3u_utils,
            "get_allowed_m3u_profiles",
            "_trimarr_orig_get_allowed_m3u_profiles",
        )

        @wraps(base_get_allowed)
        def patched_get_allowed_m3u_profiles(user):
            plugin = _get_active_plugin()
            with _pause_selection_context():
                profiles_by_account = base_get_allowed(user)
                if (
                    plugin is None
                    or not isinstance(profiles_by_account, dict)
                    or not profiles_by_account
                ):
                    return profiles_by_account

                config, db_available = plugin._lookup_plugin_config()
                if not plugin.is_enabled(_config=config, _db_available=db_available):
                    return profiles_by_account

                try:
                    redis_client = plugin._get_redis_client()
                    if redis_client is None:
                        plugin._log_warning(
                            "[allowlist] Redis unavailable, keeping Dispatcharr profile allowlist order."
                        )
                    else:
                        for account_id, prof_list in list(profiles_by_account.items()):
                            if len(prof_list) > 1:
                                load_snapshot = plugin._snapshot_profile_loads(
                                    prof_list, redis_client
                                )
                                sorted_list = plugin.sort_profiles_least_used(
                                    prof_list,
                                    redis_client,
                                    _config=config,
                                    _load_snapshot=load_snapshot,
                                )
                                profiles_by_account[account_id] = sorted_list
                                plugin._log_selection_decision(
                                    source="allowlist",
                                    candidates_before=prof_list,
                                    sorted_active=sorted_list,
                                    chosen_profile=sorted_list[0],
                                    redis_client=redis_client,
                                    _config=config,
                                    _load_snapshot=load_snapshot,
                                )
                except Exception as exc:
                    plugin._log_warning(
                        "[allowlist] Error sorting allowed M3U profiles, keeping default order: %s",
                        exc,
                    )

                return profiles_by_account

        m3u_utils.get_allowed_m3u_profiles = _stamp_wrapper(
            patched_get_allowed_m3u_profiles, self._hook_token, base_get_allowed
        )

    def stop(self, context=None):
        """
        Called by Dispatcharr's PluginManager when the plugin is disabled, reloaded, or deleted.
        Restores all Dispatcharr functions/methods owned by this generation and clears the active ref.
        """
        global _ACTIVE_PLUGIN_REF

        finalizer = getattr(self, "_finalizer", None)
        if finalizer is not None:
            finalizer.detach()

        _unhook_for_token(self._hook_token)

        ctx_settings = context.get("settings") if isinstance(context, dict) else None
        raw_lvl = (
            ctx_settings.get("log_level")
            if isinstance(ctx_settings, dict)
            else self._cached_settings.get("log_level")
        )
        if raw_lvl is None:
            stop_state = getattr(self, "_stop_state", None)
            if isinstance(stop_state, dict):
                raw_lvl = stop_state.get("log_level")
        stop_log_level = str(raw_lvl or "standard").strip().lower()
        if stop_log_level not in VALID_LOG_LEVELS:
            stop_log_level = "standard"

        reason = context.get("reason") if isinstance(context, dict) else None
        self._log_lifecycle(
            "Plugin stopped and original hooks restored (reason=%s).",
            reason or "unspecified",
            log_level=stop_log_level,
            act_logger=(context or {}).get("logger") if isinstance(context, dict) else None,
        )

        if _get_active_plugin() is self:
            _ACTIVE_PLUGIN_REF = None

    def _is_owned_hook(self, fn) -> bool:
        return fn is not None and getattr(fn, "_trimarr_hook_token", None) is self._hook_token

    def _get_hook_states(self) -> dict:
        states = {}

        qs_mod = sys.modules.get("django.db.models.query")
        states["queryset_iter"] = bool(
            qs_mod is not None
            and hasattr(qs_mod, "QuerySet")
            and self._is_owned_hook(getattr(qs_mod.QuerySet, "__iter__", None))
        )

        channels_mod = sys.modules.get("apps.channels.models")
        states["channels"] = bool(
            channels_mod is not None
            and hasattr(channels_mod, "Channel")
            and self._is_owned_hook(getattr(channels_mod.Channel, "get_stream", None))
            and hasattr(channels_mod, "Stream")
            and self._is_owned_hook(getattr(channels_mod.Stream, "get_stream", None))
        )

        url_utils = sys.modules.get("apps.proxy.live_proxy.url_utils")
        live_proxy_ok = bool(
            url_utils is not None
            and all(
                self._is_owned_hook(getattr(url_utils, fn_name, None))
                for fn_name in (
                    "pick_stream_m3u_profile_id",
                    "get_stream_info_for_switch",
                    "get_alternate_streams",
                )
            )
        )
        if live_proxy_ok:
            for mod_path, fn_names in _LIVE_PROXY_CONSUMER_BINDINGS:
                mod = sys.modules.get(mod_path)
                if mod is None:
                    continue
                for fn_name in fn_names:
                    if hasattr(mod, fn_name) and not self._is_owned_hook(
                        getattr(mod, fn_name, None)
                    ):
                        live_proxy_ok = False
                        break
                if not live_proxy_ok:
                    break
        states["live_proxy"] = live_proxy_ok

        vod_views = sys.modules.get("apps.proxy.vod_proxy.views")
        states["vod_proxy"] = bool(
            vod_views is not None
            and hasattr(vod_views, "_get_m3u_profile")
            and self._is_owned_hook(getattr(vod_views, "_get_m3u_profile", None))
        )

        ts_views = sys.modules.get("apps.timeshift.views")
        states["timeshift"] = bool(
            ts_views is not None
            and hasattr(ts_views, "_prepare_catchup_stream_attempt")
            and self._is_owned_hook(
                getattr(ts_views, "_prepare_catchup_stream_attempt", None)
            )
        )

        m3u_utils = sys.modules.get("apps.m3u.utils")
        states["m3u_utils"] = bool(
            m3u_utils is not None
            and hasattr(m3u_utils, "get_allowed_m3u_profiles")
            and self._is_owned_hook(
                getattr(m3u_utils, "get_allowed_m3u_profiles", None)
            )
        )

        return states

    def run(self, action: str, params: dict = None, context: dict = None) -> dict:
        """
        Handles synchronous administrative actions triggered from the Dispatcharr UI.
        """
        act_logger = (context or {}).get("logger") or logger
        if context and isinstance(context.get("settings"), dict):
            self._cached_settings.update(context["settings"])
            ctx_lvl = context["settings"].get("log_level")
            if ctx_lvl is not None:
                norm_lvl = str(ctx_lvl).strip().lower()
                if norm_lvl in VALID_LOG_LEVELS and isinstance(
                    getattr(self, "_stop_state", None), dict
                ):
                    self._stop_state["log_level"] = norm_lvl

        if action == "status_check":
            hook_states = self._get_hook_states()
            all_hooked = all(hook_states.values())
            any_hooked = any(hook_states.values())
            config, db_available = self._lookup_plugin_config()
            enabled = self.is_enabled(_config=config, _db_available=db_available)
            tie_breaker = self.get_setting("tie_breaker", "default_first", _config=config)
            log_level = self._get_log_level(_config=config)

            if enabled and all_hooked:
                result_status = "ok"
                state_label = "ACTIVE"
            elif enabled and any_hooked:
                result_status = "partial"
                state_label = "PARTIALLY HOOKED"
            elif not enabled:
                result_status = "ok"
                state_label = "DISABLED"
            else:
                result_status = "partial"
                state_label = "UNHOOKED"

            hook_summary = ", ".join(
                f"{k}={'ok' if v else 'unhooked'}" for k, v in hook_states.items()
            )
            self._log_lifecycle(
                "Action status_check: status=%s, version=%s, enabled=%s, all_hooked=%s, tie_breaker=%s, log_level=%s",
                result_status,
                self.version,
                enabled,
                all_hooked,
                tie_breaker,
                log_level,
                log_level=log_level,
                act_logger=act_logger,
            )
            return {
                "status": result_status,
                "version": self.version,
                "is_enabled": enabled,
                "is_hooked": all_hooked,
                "hook_states": hook_states,
                "tie_breaker": tie_breaker,
                "log_level": log_level,
                "message": (
                    f"Trimarr v{self.version} is {state_label} "
                    f"(tie_breaker={tie_breaker}, log_level={log_level}). "
                    f"Hooks (executing Celery worker): [{hook_summary}]"
                ),
            }

        if action == "inspect_profiles":
            try:
                from apps.m3u.models import M3UAccount

                redis_client = self._get_redis_client()
                redis_available = redis_client is not None
                config, _db_avail = self._lookup_plugin_config()
                acct_qs = M3UAccount.objects.filter(is_active=True)
                if (
                    hasattr(acct_qs, "select_related")
                    and not type(acct_qs).__module__.startswith("unittest.mock")
                ):
                    acct_qs = acct_qs.select_related("server_group")
                accounts = acct_qs.prefetch_related("profiles")
                account_summaries = []
                lines = []

                for account in accounts:
                    active_profiles = [
                        p for p in account.profiles.all() if getattr(p, "is_active", True)
                    ]
                    if not active_profiles:
                        continue

                    has_active_default = any(
                        getattr(p, "is_default", False) for p in active_profiles
                    )
                    load_snapshot = (
                        self._snapshot_profile_loads(active_profiles, redis_client)
                        if redis_available
                        else None
                    )
                    sorted_profiles = (
                        self.sort_profiles_least_used(
                            active_profiles,
                            redis_client,
                            _config=config,
                            _load_snapshot=load_snapshot,
                        )
                        if redis_available
                        else active_profiles
                    )
                    next_profile = None
                    prof_details = []

                    for p in sorted_profiles:
                        if redis_available:
                            prof_c, cred_c, count, has_cap = self._get_snapshot_entry(
                                p, load_snapshot, redis_client
                            )
                        else:
                            prof_c, cred_c, count, has_cap = 0, 0, 0, True
                        if has_active_default and next_profile is None and has_cap:
                            next_profile = p
                        detail = {
                            "id": p.id,
                            "name": p.name,
                            "is_default": bool(p.is_default),
                            "active_connections": count,
                            "max_streams": p.max_streams,
                            "has_capacity": has_cap,
                        }
                        if cred_c > prof_c:
                            detail["local_connections"] = prof_c
                            detail["group_connections"] = cred_c
                        prof_details.append(detail)

                    if not has_active_default:
                        next_label = "NONE (no active default profile)"
                    elif next_profile is not None:
                        next_label = f"{next_profile.name} (id={next_profile.id})"
                    else:
                        next_label = "NONE (all at capacity)"
                    prof_str = ", ".join(
                        f"{d['name']}: {d['active_connections']}/{'inf' if d['max_streams'] == 0 else d['max_streams']}"
                        + (
                            f" (local={d['local_connections']}, group={d['group_connections']})"
                            if "group_connections" in d
                            else ""
                        )
                        for d in prof_details
                    )
                    lines.append(f"{account.name} -> Next: {next_label} [{prof_str}]")
                    account_summaries.append(
                        {
                            "account_id": account.id,
                            "account_name": account.name,
                            "has_active_default": has_active_default,
                            "next_profile_id": next_profile.id if next_profile else None,
                            "next_profile_name": next_profile.name if next_profile else None,
                            "profiles": prof_details,
                        }
                    )

                msg = (
                    " | ".join(lines)
                    if lines
                    else "No active M3U accounts with active profiles found."
                )
                result_status = "ok"
                if not redis_available:
                    result_status = "partial"
                    msg = (
                        "WARNING: Redis unavailable; counts shown as 0/N (fallback order). "
                        + msg
                    )
                self._log_detail(
                    "Action inspect_profiles: %s",
                    msg,
                    log_level=self._get_log_level(_config=config),
                    act_logger=act_logger,
                )
                return {
                    "status": result_status,
                    "redis_available": redis_available,
                    "accounts": account_summaries,
                    "message": msg,
                }
            except Exception as exc:
                act_logger.exception("[Trimarr] Failed to inspect profiles: %s", exc)
                return {
                    "status": "error",
                    "error": f"Failed to inspect profiles: {exc}",
                    "message": f"Failed to inspect profiles: {exc}",
                }

        return {
            "status": "error",
            "error": f"Unknown action: {action}",
            "message": f"Unknown action: {action}",
        }
