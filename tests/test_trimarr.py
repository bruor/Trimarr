import ast
import gc
import importlib.util
import json
import os
import sys
import types
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock


class FakeRedis:
    def __init__(self):
        self.store = {}
        self.hashes = {}
        self.get_calls = []
        self.get_error = None

    def get(self, key):
        self.get_calls.append(key)
        if self.get_error is not None:
            raise self.get_error
        return self.store.get(key)

    def set(self, key, val):
        self.store[key] = str(val)

    def incr(self, key):
        val = int(self.store.get(key, 0) or 0) + 1
        self.store[key] = str(val)
        return val

    def decr(self, key):
        val = int(self.store.get(key, 0) or 0) - 1
        self.store[key] = str(val)
        return val

    def hgetall(self, key):
        return dict(self.hashes.get(key, {}))

    def hset(self, key, field, val):
        self.hashes.setdefault(key, {})[field] = val


class FakeProfileQuerySet:
    """Simulates Django's QuerySet for M3UAccountProfile."""

    class M3UAccountProfile:
        pass

    model = M3UAccountProfile

    def __init__(self, items, model=None):
        self._items = list(items)
        if model is not None:
            self.model = model

    def __iter__(self):
        return iter(self._items)

    def __getitem__(self, k):
        if isinstance(k, slice):
            return FakeProfileQuerySet(self._items[k], model=self.model)
        return self._items[k]

    def filter(self, **kwargs):
        filtered = list(self._items)
        if "is_active" in kwargs:
            filtered = [p for p in filtered if p.is_active == kwargs["is_active"]]
        if "is_default" in kwargs:
            filtered = [p for p in filtered if p.is_default == kwargs["is_default"]]
        if "id" in kwargs:
            filtered = [p for p in filtered if p.id == kwargs["id"]]
        if "id__in" in kwargs:
            allowed = set(kwargs["id__in"])
            filtered = [p for p in filtered if p.id in allowed]
        return FakeProfileQuerySet(filtered, model=self.model)

    def select_related(self, *args, **kwargs):
        return self

    def order_by(self, *args, **kwargs):
        return self

    def first(self):
        # Match real Django's QuerySet.first() which iterates self[:1] via QuerySet.__iter__
        for obj in self[:1]:
            return obj
        return None

    def get(self, **kwargs):
        res = self.filter(**kwargs).first()
        if res is None:
            raise Exception("DoesNotExist")
        return res

    def all(self):
        return FakeProfileQuerySet(self._items, model=self.model)


class TestTrimarrPlugin(unittest.TestCase):
    _MANAGED_MODULES = (
        "core",
        "core.utils",
        "django",
        "django.db",
        "django.db.models",
        "django.db.models.query",
        "apps",
        "apps.m3u",
        "apps.m3u.connection_pool",
        "apps.m3u.utils",
        "apps.m3u.models",
        "apps.channels",
        "apps.channels.models",
        "apps.proxy",
        "apps.proxy.live_proxy",
        "apps.proxy.live_proxy.url_utils",
        "apps.proxy.live_proxy.input",
        "apps.proxy.live_proxy.input.manager",
        "apps.proxy.live_proxy.views",
        "apps.proxy.live_proxy.services",
        "apps.proxy.live_proxy.services.channel_service",
        "apps.proxy.vod_proxy",
        "apps.proxy.vod_proxy.views",
        "apps.timeshift",
        "apps.timeshift.views",
        "apps.plugins",
        "apps.plugins.models",
        "plugin",
    )

    def setUp(self):
        self._saved_modules = {
            name: sys.modules.get(name) for name in self._MANAGED_MODULES
        }
        self._saved_module_present = {
            name: name in sys.modules for name in self._MANAGED_MODULES
        }
        self.fake_redis = FakeRedis()
        self.cred_counts = {}

        # 1. Mock core.utils.RedisClient
        mock_core_utils = types.ModuleType("core.utils")
        mock_redis_cls = MagicMock()
        mock_redis_cls.get_client.return_value = self.fake_redis
        mock_core_utils.RedisClient = mock_redis_cls
        sys.modules["core"] = types.ModuleType("core")
        sys.modules["core.utils"] = mock_core_utils

        # 2. Mock django.db.models.query.QuerySet
        mock_django_query = types.ModuleType("django.db.models.query")
        mock_django_query.QuerySet = FakeProfileQuerySet
        sys.modules["django"] = types.ModuleType("django")
        sys.modules["django.db"] = types.ModuleType("django.db")
        sys.modules["django.db.models"] = types.ModuleType("django.db.models")
        sys.modules["django.db.models.query"] = mock_django_query

        # 3. Mock apps.m3u.connection_pool
        mock_conn_pool = types.ModuleType("apps.m3u.connection_pool")

        def profile_connections_key(profile_id: int) -> str:
            return f"profile_connections:{profile_id}"

        def get_profile_connection_count(profile, redis_client) -> int:
            return int(redis_client.get(profile_connections_key(profile.id)) or 0)

        def get_credential_connection_count(profile, redis_client) -> int:
            return int(self.cred_counts.get(profile.id, 0))

        def profile_has_capacity_for_selection(profile, redis_client) -> bool:
            if profile.max_streams == 0:
                return True
            return get_profile_connection_count(profile, redis_client) < profile.max_streams

        def group_has_capacity_for_profile(profile, redis_client) -> bool:
            if profile.max_streams == 0:
                return True
            cred_c = get_credential_connection_count(profile, redis_client)
            return cred_c < profile.max_streams

        def pool_has_capacity_for_profile(profile, redis_client) -> bool:
            return profile_has_capacity_for_selection(
                profile, redis_client
            ) and group_has_capacity_for_profile(profile, redis_client)

        def reserve_profile_slot(profile, redis_client):
            key = profile_connections_key(profile.id)
            count = 0
            if profile.max_streams > 0:
                count = redis_client.incr(key)
                if count > profile.max_streams:
                    redis_client.decr(key)
                    return False, count - 1, "profile_full"
            if not group_has_capacity_for_profile(profile, redis_client):
                if profile.max_streams > 0:
                    redis_client.decr(key)
                return False, count - 1 if profile.max_streams > 0 else 0, "credential_full"
            return True, count, None

        mock_conn_pool.profile_connections_key = profile_connections_key
        mock_conn_pool.get_profile_connection_count = get_profile_connection_count
        mock_conn_pool.get_credential_connection_count = get_credential_connection_count
        mock_conn_pool.pool_has_capacity_for_profile = pool_has_capacity_for_profile
        mock_conn_pool.reserve_profile_slot = reserve_profile_slot
        sys.modules["apps"] = types.ModuleType("apps")
        sys.modules["apps.m3u"] = types.ModuleType("apps.m3u")
        sys.modules["apps.m3u.connection_pool"] = mock_conn_pool

        # 4. Create test M3UAccount & 3 profiles (cred1 default, cred2, cred3)
        self.account = SimpleNamespace(
            id=10,
            name="Provider Alpha",
            is_active=True,
            account_type="XC",
        )
        self.prof1 = SimpleNamespace(
            id=101,
            name="cred1_default",
            is_default=True,
            is_active=True,
            max_streams=3,
            m3u_account=self.account,
            m3u_account_id=10,
        )
        self.prof2 = SimpleNamespace(
            id=102,
            name="cred2",
            is_default=False,
            is_active=True,
            max_streams=3,
            m3u_account=self.account,
            m3u_account_id=10,
        )
        self.prof3 = SimpleNamespace(
            id=103,
            name="cred3",
            is_default=False,
            is_active=True,
            max_streams=3,
            m3u_account=self.account,
            m3u_account_id=10,
        )
        self.account.profiles = FakeProfileQuerySet([self.prof1, self.prof2, self.prof3])

        # 5. Mock apps.channels.models (Channel & Stream using Dispatcharr's exact profile walk)
        mock_channels_models = types.ModuleType("apps.channels.models")
        mock_channels_models.reserve_profile_slot = mock_conn_pool.reserve_profile_slot

        class FakeChannel:
            def __init__(self, account):
                self.id = 1
                self.uuid = "chan-uuid-1"
                self.account = account
                self.streams = FakeProfileQuerySet(
                    [SimpleNamespace(id=999, m3u_account=account)],
                    model=SimpleNamespace(__name__="Stream"),
                )

            def get_stream(self, requester=None, allowed_m3u_profiles=None):
                for stream in self.streams.all().order_by("channelstream__order"):
                    m3u_account = stream.m3u_account
                    m3u_profiles = m3u_account.profiles.filter(is_active=True)
                    default_profile = next(
                        (obj for obj in m3u_profiles if obj.is_default), None
                    )
                    if not default_profile:
                        continue
                    profiles = [default_profile] + [
                        obj for obj in m3u_profiles if not obj.is_default
                    ]
                    for profile in profiles:
                        reserved, _count, _reason = mock_channels_models.reserve_profile_slot(
                            profile, m3u_account._redis
                        )
                        if reserved:
                            return stream.id, profile.id, None, True
                return None, None, "All active M3U profiles have reached maximum connection limits", False

        class FakeStream:
            def __init__(self, account):
                self.id = 55
                self.m3u_account = account

            def get_stream(self, requester=None, preferred_profile_id=None):
                if preferred_profile_id is not None:
                    prof = self.m3u_account.profiles.filter(
                        id=preferred_profile_id, is_active=True
                    ).first()
                    if not prof:
                        return None, None, "Unavailable", False
                    reserved, _, _ = mock_channels_models.reserve_profile_slot(
                        prof, self.m3u_account._redis
                    )
                    return (
                        (self.id, prof.id, None, True)
                        if reserved
                        else (None, None, "Full", False)
                    )

                m3u_profiles = self.m3u_account.profiles.all()
                default_profile = next(
                    (obj for obj in m3u_profiles if obj.is_default), None
                )
                profiles = [default_profile] + [
                    obj for obj in m3u_profiles if not obj.is_default
                ]
                for profile in profiles:
                    if not profile.is_active:
                        continue
                    reserved, _, _ = mock_channels_models.reserve_profile_slot(
                        profile, self.m3u_account._redis
                    )
                    if reserved:
                        return self.id, profile.id, None, True
                return None, None, "Full", False

        self.account._redis = self.fake_redis
        mock_channels_models.Channel = FakeChannel
        mock_channels_models.Stream = FakeStream
        sys.modules["apps.channels"] = types.ModuleType("apps.channels")
        sys.modules["apps.channels.models"] = mock_channels_models

        # 6. Mock apps.proxy.live_proxy.url_utils
        mock_url_utils = types.ModuleType("apps.proxy.live_proxy.url_utils")

        def pick_stream_m3u_profile_id(stream, allowed_m3u_profiles=None):
            m3u_profiles = list(stream.m3u_account.profiles.filter(is_active=True))
            default_profile = next((p for p in m3u_profiles if p.is_default), None)
            if not default_profile:
                return None
            candidates = [default_profile] + [p for p in m3u_profiles if not p.is_default]
            for profile in candidates:
                if pool_has_capacity_for_profile(profile, self.fake_redis):
                    return profile.id
            return None

        mock_url_utils.pick_stream_m3u_profile_id = pick_stream_m3u_profile_id
        mock_url_utils.get_stream_info_for_switch = lambda *a, **kw: None
        mock_url_utils.get_alternate_streams = lambda *a, **kw: []
        sys.modules["apps.proxy"] = types.ModuleType("apps.proxy")
        sys.modules["apps.proxy.live_proxy"] = types.ModuleType("apps.proxy.live_proxy")
        sys.modules["apps.proxy.live_proxy.url_utils"] = mock_url_utils

        # 7. Mock apps.proxy.vod_proxy.views._get_m3u_profile
        mock_vod_views = types.ModuleType("apps.proxy.vod_proxy.views")

        class FakeM3UAccountProfileManager:
            def __init__(self, account):
                self._account = account

            def filter(self, **kwargs):
                return self._account.profiles.filter(**kwargs)

            def select_related(self, *args):
                return self._account.profiles

        class FakeM3UAccountProfileModel:
            DoesNotExist = Exception

        FakeM3UAccountProfileModel.objects = FakeM3UAccountProfileManager(self.account)
        mock_vod_views.M3UAccountProfile = FakeM3UAccountProfileModel

        def _get_m3u_profile(
            m3u_account, profile_id, session_id=None, restrict_to_profile_ids=None
        ):
            if session_id:
                conn_data = self.fake_redis.hgetall(f"vod_persistent_connection:{session_id}")
                if conn_data and conn_data.get("m3u_profile_id"):
                    pid = int(conn_data["m3u_profile_id"])
                    prof = m3u_account.profiles.filter(id=pid, is_active=True).first()
                    if prof:
                        return (prof, get_profile_connection_count(prof, self.fake_redis))

            if profile_id and (
                restrict_to_profile_ids is None or profile_id in restrict_to_profile_ids
            ):
                prof = m3u_account.profiles.filter(id=profile_id, is_active=True).first()
                if prof and pool_has_capacity_for_profile(prof, self.fake_redis):
                    return (prof, get_profile_connection_count(prof, self.fake_redis))

            m3u_profiles = m3u_account.profiles.filter(is_active=True)
            if restrict_to_profile_ids is not None:
                m3u_profiles = m3u_profiles.filter(id__in=restrict_to_profile_ids)
            default_profile = m3u_profiles.filter(is_default=True).first()
            if not default_profile:
                return None
            profiles = [default_profile] + list(m3u_profiles.filter(is_default=False))
            for prof in profiles:
                if pool_has_capacity_for_profile(prof, self.fake_redis):
                    return (prof, get_profile_connection_count(prof, self.fake_redis))
            return None

        mock_vod_views._get_m3u_profile = _get_m3u_profile
        sys.modules["apps.proxy.vod_proxy"] = types.ModuleType("apps.proxy.vod_proxy")
        sys.modules["apps.proxy.vod_proxy.views"] = mock_vod_views

        # 8. Mock apps.timeshift.views._prepare_catchup_stream_attempt
        mock_ts_views = types.ModuleType("apps.timeshift.views")
        mock_ts_views.reserve_profile_slot = mock_conn_pool.reserve_profile_slot

        def _prepare_catchup_stream_attempt(
            catchup_stream, *, timestamp, redis_client, reserve=True, profile=None
        ):
            m3u_account = catchup_stream.m3u_account
            if m3u_account is None or m3u_account.account_type != "XC":
                return None, False
            if (getattr(catchup_stream, "custom_properties", None) or {}).get(
                "stream_id"
            ) is None:
                return None, False
            m3u_profiles = list(m3u_account.profiles.filter(is_active=True))
            default_profile = next((p for p in m3u_profiles if p.is_default), None)
            if default_profile is None and profile is None:
                return None, False
            timezone_profile = default_profile or profile
            profile_walk = (
                [profile]
                if profile is not None
                else [default_profile] + [p for p in m3u_profiles if not p.is_default]
            )
            for cand in profile_walk:
                if reserve:
                    ok, _, _ = mock_ts_views.reserve_profile_slot(cand, redis_client)
                    if ok:
                        return (
                            SimpleNamespace(
                                profile=cand, timezone_profile=timezone_profile
                            ),
                            False,
                        )
                elif pool_has_capacity_for_profile(cand, redis_client):
                    return (
                        SimpleNamespace(
                            profile=cand, timezone_profile=timezone_profile
                        ),
                        False,
                    )
            return None, True

        mock_ts_views._prepare_catchup_stream_attempt = _prepare_catchup_stream_attempt
        sys.modules["apps.timeshift"] = types.ModuleType("apps.timeshift")
        sys.modules["apps.timeshift.views"] = mock_ts_views

        # 9. Mock apps.m3u.utils.get_allowed_m3u_profiles & apps.m3u.models.M3UAccount
        mock_m3u_utils = types.ModuleType("apps.m3u.utils")
        mock_m3u_utils.get_allowed_m3u_profiles = lambda user: {
            10: [self.prof1, self.prof2, self.prof3]
        }
        sys.modules["apps.m3u.utils"] = mock_m3u_utils

        mock_m3u_models = types.ModuleType("apps.m3u.models")
        mock_m3u_account_cls = MagicMock()
        mock_m3u_account_cls.objects.filter.return_value.prefetch_related.return_value = [
            self.account
        ]
        mock_m3u_models.M3UAccount = mock_m3u_account_cls
        sys.modules["apps.m3u.models"] = mock_m3u_models

        sys.modules.pop("apps.plugins.models", None)

        import plugin

        self.plugin_mod = plugin
        self.plugin = plugin.Plugin()

    def tearDown(self):
        if hasattr(self, "plugin") and self.plugin:
            self.plugin.stop(context={"reason": "tearDown"})
        for name in self._MANAGED_MODULES:
            if self._saved_module_present.get(name):
                sys.modules[name] = self._saved_modules[name]
            else:
                sys.modules.pop(name, None)

    def test_live_channel_least_connections_balancing(self):
        """
        Verify new channel connections spread evenly across cred1 -> cred2 -> cred3
        instead of saturating cred1 before touching cred2/cred3.
        """
        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)

        # Round 1: 0 connections on all -> cred1 (101), then cred2 (102), then cred3 (103)
        _, p1, _, _ = chan.get_stream()
        _, p2, _, _ = chan.get_stream()
        _, p3, _, _ = chan.get_stream()
        self.assertEqual([p1, p2, p3], [101, 102, 103])

        # Round 2: all at 1 connection -> cred1 (101), then cred2 (102), then cred3 (103)
        _, p4, _, _ = chan.get_stream()
        _, p5, _, _ = chan.get_stream()
        _, p6, _, _ = chan.get_stream()
        self.assertEqual([p4, p5, p6], [101, 102, 103])

        # Simulate a stream disconnecting from cred2 (102): counts are now 101=2, 102=1, 103=2
        self.fake_redis.decr("profile_connections:102")

        # Next stream MUST pick cred2 (102) because it has 1 < 2 connections
        _, p7, _, _ = chan.get_stream()
        self.assertEqual(p7, 102)

    def test_skips_profile_at_capacity_with_lower_absolute_connections(self):
        """
        If cred1 has max_streams=1 and is at 1/1 (full), while cred2 is at 2/5 and cred3 is at 1/5,
        Trimarr must skip cred1 (at capacity) and pick cred3 (1/5 < 2/5).
        """
        self.prof1.max_streams = 1
        self.prof2.max_streams = 5
        self.prof3.max_streams = 5

        self.fake_redis.set("profile_connections:101", 1)  # 1/1 FULL
        self.fake_redis.set("profile_connections:102", 2)  # 2/5 available
        self.fake_redis.set("profile_connections:103", 1)  # 1/5 available (least used)

        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)

        _, selected_id, _, _ = chan.get_stream()
        self.assertEqual(selected_id, 103)

    def test_server_group_shared_credential_pool_awareness(self):
        """
        If cred2 has 0 local profile connections but 2 connections via a shared ServerGroup
        credential pool, while cred3 has 1 connection, cred3 (1 < 2) must be selected.
        """
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.cred_counts[102] = 2  # Shared ServerGroup login has 2 active streams
        self.fake_redis.set("profile_connections:103", 1)

        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)

        _, selected_id, _, _ = chan.get_stream()
        self.assertEqual(selected_id, 103)

    def test_vod_least_connections_and_session_stickiness(self):
        """
        Verify VOD _get_m3u_profile selects the least-used profile for new sessions,
        but keeps existing sessions sticky to their assigned profile for HTTP Range requests.
        """
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]

        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 1)
        self.fake_redis.set("profile_connections:103", 0)

        # New session without existing Redis hash selects cred3 (103, 0 connections)
        prof, count = vod_views._get_m3u_profile(self.account, None, session_id="new-sess")
        self.assertEqual(prof.id, 103)
        self.assertEqual(count, 0)

        # Existing session bound to cred1 (101) stays on cred1 even though cred3 has 0 connections
        self.fake_redis.hset("vod_persistent_connection:existing-sess", "m3u_profile_id", "101")
        prof_sticky, _ = vod_views._get_m3u_profile(
            self.account, None, session_id="existing-sess"
        )
        self.assertEqual(prof_sticky.id, 101)

    def test_timeshift_least_connections_preserves_default_timezone_profile(self):
        """
        Verify catchup stream selection picks the least-used profile while preserving
        default_profile for provider timezone resolution.
        """
        ts_views = sys.modules["apps.timeshift.views"]

        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)

        catchup_stream = SimpleNamespace(
            m3u_account=self.account, custom_properties={"stream_id": 12345}
        )
        target, blocked = ts_views._prepare_catchup_stream_attempt(
            catchup_stream,
            timestamp=1700000000,
            redis_client=self.fake_redis,
            reserve=True,
            profile=None,
        )
        self.assertFalse(blocked)
        self.assertIsNotNone(target)
        self.assertEqual(target.profile.id, 102)
        # Timezone profile must still be the account's true default profile (101)
        self.assertEqual(target.timezone_profile.id, 101)

    def test_allowed_m3u_profiles_sorted_by_least_used(self):
        """Verify get_allowed_m3u_profiles returns each account's allowlist sorted by least load."""
        m3u_utils = sys.modules["apps.m3u.utils"]

        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 1)
        self.fake_redis.set("profile_connections:103", 0)

        allowed = m3u_utils.get_allowed_m3u_profiles(user=SimpleNamespace())
        self.assertEqual([p.id for p in allowed[10]], [103, 102, 101])

    def test_utilization_tie_breaker(self):
        """
        When tied at 1 active connection, `utilization` tie-breaker prefers the profile
        with larger max_streams (1/5 = 20% utilization over 1/2 = 50% utilization).
        """
        self.plugin._cached_settings["tie_breaker"] = "utilization"
        self.prof1.max_streams = 2
        self.prof2.max_streams = 5
        self.prof3.max_streams = 2

        self.fake_redis.set("profile_connections:101", 1)  # 50%
        self.fake_redis.set("profile_connections:102", 1)  # 20%
        self.fake_redis.set("profile_connections:103", 1)  # 50%

        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)

        _, selected_id, _, _ = chan.get_stream()
        self.assertEqual(selected_id, 102)

    def test_disabling_plugin_or_stopping_restores_linear_failover(self):
        """
        Verify toggling enabled=False or calling stop() immediately reverts Dispatcharr
        to its default linear failover (cred1 until full 3/3, then cred2), and reload works.
        """
        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)

        # 1. Disable via setting
        self.plugin._cached_settings["enabled"] = False
        _, p1, _, _ = chan.get_stream()
        _, p2, _, _ = chan.get_stream()
        _, p3, _, _ = chan.get_stream()
        _, p4, _, _ = chan.get_stream()
        self.assertEqual([p1, p2, p3, p4], [101, 101, 101, 102])

        # 2. Re-enable, then stop() explicitly -> every hook is restored
        self.plugin._cached_settings["enabled"] = True
        self.fake_redis.store.clear()
        self.plugin.stop(context={"reason": "test_stop", "settings": {"log_level": "errors"}})
        self.assertFalse(any(self.plugin._get_hook_states().values()))
        self.assertIsNone(self.plugin_mod.ACTIVE_PLUGIN)

        _, s1, _, _ = chan.get_stream()
        _, s2, _, _ = chan.get_stream()
        _, s3, _, _ = chan.get_stream()
        _, s4, _, _ = chan.get_stream()
        self.assertEqual([s1, s2, s3, s4], [101, 101, 101, 102])

        # 3. Reload idempotency: Plugin() -> stop() -> Plugin()
        self.fake_redis.store.clear()
        self.plugin = self.plugin_mod.Plugin()
        self.assertTrue(all(self.plugin._get_hook_states().values()))
        _, r1, _, _ = chan.get_stream()
        _, r2, _, _ = chan.get_stream()
        _, r3, _, _ = chan.get_stream()
        self.assertEqual([r1, r2, r3], [101, 102, 103])

    def test_ui_actions_status_and_inspect(self):
        """Verify status_check and inspect_profiles UI actions return accurate diagnostics."""
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)

        status_res = self.plugin.run("status_check", {}, {})
        self.assertEqual(status_res["status"], "ok")
        self.assertTrue(status_res["is_enabled"])
        self.assertTrue(status_res["is_hooked"])

        inspect_res = self.plugin.run("inspect_profiles", {}, {})
        self.assertEqual(inspect_res["status"], "ok")
        self.assertEqual(len(inspect_res["accounts"]), 1)
        self.assertEqual(inspect_res["accounts"][0]["next_profile_id"], 102)
        self.assertIn("cred2 (id=102)", inspect_res["message"])

    def test_random_tie_breaker_queryset_consistency(self):
        """
        Verify that with tie_breaker='random', iterating the same QuerySet twice
        (once for `default_profile` and once for `[not is_default]`) always yields
        all 3 distinct profiles with no duplicates or dropped profiles.
        """
        self.plugin._cached_settings["tie_breaker"] = "random"

        for _ in range(30):
            with self.plugin_mod._profile_selection_context():
                m3u_profiles = self.account.profiles.filter(is_active=True)
                default_profile = next(
                    (obj for obj in m3u_profiles if obj.is_default), None
                )
                self.assertIsNotNone(default_profile)
                profiles = [default_profile] + [
                    obj for obj in m3u_profiles if not obj.is_default
                ]
                self.assertEqual(len(profiles), 3)
                self.assertEqual({p.id for p in profiles}, {101, 102, 103})

    def test_live_db_settings_update_not_stale_cached(self):
        """
        Verify that updating PluginConfig.settings in Dispatcharr's database
        is immediately reflected on the very next stream selection without restart,
        and that evaluating PluginConfig.objects.filter(...).first() via QuerySet.__iter__
        inside a selection context never causes infinite recursion.
        """
        class FakePluginConfigModel:
            pass

        mock_config = MagicMock()
        mock_config.enabled = True
        mock_config.settings = {"enabled": True, "tie_breaker": "default_first"}

        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.side_effect = (
            lambda **kw: FakeProfileQuerySet([mock_config], model=FakePluginConfigModel)
        )
        mock_models.PluginConfig = mock_plugin_config_cls
        sys.modules["apps.plugins.models"] = mock_models

        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)

        # Enabled: first 2 streams pick 101 then 102
        _, p1, _, _ = chan.get_stream()
        _, p2, _, _ = chan.get_stream()
        self.assertEqual([p1, p2], [101, 102])

        # Disable via DB settings: next stream reverts to linear failover (101 has 1/3 capacity)
        mock_config.settings = {"enabled": False, "tie_breaker": "default_first"}
        _, p3, _, _ = chan.get_stream()
        self.assertEqual(p3, 101)

    def test_manifest_v2_and_action_results_json_safe(self):
        """
        Verify Dispatcharr 0.34+ manifest_version=2 metadata, capability declarations,
        authoritative plugin.json/Plugin parity, and strict JSON action serialization.
        """
        manifest_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "plugin.json"
        )
        with open(manifest_path, "r", encoding="utf-8") as fh:
            manifest = json.load(fh)

        self.assertEqual(manifest.get("manifest_version"), 2)
        self.assertEqual(manifest.get("capabilities"), ["proxy_internals"])
        self.assertEqual(manifest.get("name"), self.plugin.name)
        self.assertEqual(manifest.get("version"), self.plugin.version)
        self.assertEqual(manifest.get("help_url"), self.plugin.help_url)
        self.assertEqual(manifest.get("fields"), self.plugin.fields)
        self.assertEqual(manifest.get("actions"), self.plugin.actions)

        for action_id in ("status_check", "inspect_profiles", "unknown_action"):
            res = self.plugin.run(action_id, {}, {"settings": {}})
            # Matches Dispatcharr 0.34+ run_plugin_action_task check
            encoded = json.dumps(res, allow_nan=False)
            self.assertIsInstance(encoded, str)

    def test_logging_levels_standard_verbose_and_errors(self):
        """
        Verify standard/verbose/errors log_level filtering, single-emit per QuerySet
        evaluation, ServerGroup annotation, and VOD stickiness logging.
        """
        Channel = sys.modules["apps.channels.models"].Channel
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        chan = Channel(self.account)

        # 1. Standard (default): kept-default is suppressed at INFO; override logs ONCE at INFO
        self.plugin._cached_settings["log_level"] = "standard"
        with self.assertLogs(self.plugin_mod.logger, level="INFO") as cm:
            # Stream 1 keeps default (cred1, 0/3) -> NOT logged at INFO
            _, p1, _, _ = chan.get_stream()
            # Stream 2 overrides default -> cred2 (0/3) -> logged ONCE at INFO
            _, p2, _, _ = chan.get_stream()
        self.assertEqual([p1, p2], [101, 102])
        override_logs = [m for m in cm.output if "OVERRIDE default" in m]
        kept_logs = [m for m in cm.output if "kept default" in m]
        self.assertEqual(len(override_logs), 1)
        self.assertEqual(len(kept_logs), 0)
        self.assertIn("[live:Channel.get_stream]", override_logs[0])
        self.assertIn("'cred2'", override_logs[0])
        self.assertIn("'cred1_default'", override_logs[0])

        # 2. Verbose: kept-default, sticky VOD session, and ServerGroup annotation log at INFO
        self.plugin._cached_settings["log_level"] = "verbose"
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.cred_counts[102] = 2  # ServerGroup effective load = 2/3
        self.fake_redis.set("profile_connections:103", 1)
        self.fake_redis.hset("vod_persistent_connection:sticky-sess", "m3u_profile_id", "101")

        with self.assertLogs(self.plugin_mod.logger, level="INFO") as cm_verbose:
            _, selected_id, _, _ = chan.get_stream()
            vod_views._get_m3u_profile(self.account, None, session_id="sticky-sess")
        self.assertEqual(selected_id, 103)
        joined = "\n".join(cm_verbose.output)
        self.assertIn("local=0, group=2", joined)
        self.assertIn("preserving sticky session 'sticky-sess'", joined)

        # 3. Errors only: suppresses INFO decisions while keeping WARNING on Redis unavailability
        self.plugin._cached_settings["log_level"] = "errors"
        sys.modules["core.utils"].RedisClient.get_client.return_value = None
        with self.assertLogs(self.plugin_mod.logger, level="INFO") as cm_err:
            _, p_fallback, _, _ = chan.get_stream()
        self.assertEqual(p_fallback, 101)
        self.assertEqual(len(cm_err.output), 1)
        self.assertIn("WARNING:", cm_err.output[0])
        self.assertIn("Redis unavailable", cm_err.output[0])

    def test_import_module_waits_for_partially_initialized_module(self):
        """Verify _import_module blocks on Python's import lock while another thread initializes a module."""
        import importlib
        import tempfile
        import threading

        started = threading.Event()
        pkg_name = "_trimarr_race_test_pkg"
        mod_name = f"{pkg_name}.views"

        with tempfile.TemporaryDirectory() as tmpdir:
            pkg_dir = os.path.join(tmpdir, pkg_name)
            os.makedirs(pkg_dir)
            with open(os.path.join(pkg_dir, "__init__.py"), "w", encoding="utf-8") as f:
                f.write("")
            with open(os.path.join(pkg_dir, "views.py"), "w", encoding="utf-8") as f:
                f.write(
                    "import sys\n"
                    "import time\n"
                    "sys._trimarr_race_started.set()\n"
                    "time.sleep(0.08)\n"
                    "def _get_m3u_profile():\n"
                    "    return 'ready'\n"
                )

            sys._trimarr_race_started = started
            sys.path.insert(0, tmpdir)
            importlib.invalidate_caches()
            errors = []

            def loader():
                try:
                    importlib.import_module(mod_name)
                except Exception as exc:
                    errors.append(exc)

            try:
                t = threading.Thread(target=loader)
                t.start()
                self.assertTrue(started.wait(timeout=2.0), "Background import did not start in time")

                # Module is now in sys.modules but partially initialized; _import_module must wait
                mod = self.plugin_mod.Plugin._import_module(mod_name)
                t.join(timeout=2.0)

                self.assertEqual(errors, [])
                self.assertIsNotNone(mod)
                self.assertTrue(hasattr(mod, "_get_m3u_profile"))
                self.assertEqual(mod._get_m3u_profile(), "ready")
            finally:
                if tmpdir in sys.path:
                    sys.path.remove(tmpdir)
                sys.modules.pop(mod_name, None)
                sys.modules.pop(pkg_name, None)
                if hasattr(sys, "_trimarr_race_started"):
                    delattr(sys, "_trimarr_race_started")

    def test_stream_get_stream_positional_requester_and_preferred_profile(self):
        """Verify Stream.get_stream accepts positional requester and honors preferred_profile_id."""
        Stream = sys.modules["apps.channels.models"].Stream
        stream = Stream(self.account)
        user = SimpleNamespace(id=7, username="alice")

        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)

        # Positional requester must NOT be mistaken for preferred_profile_id
        _, selected_id, err, ok = stream.get_stream(user)
        self.assertTrue(ok)
        self.assertIsNone(err)
        self.assertEqual(selected_id, 102)

        # Explicit preferred_profile_id bypasses least-connections balancing
        _, pinned_id, err2, ok2 = stream.get_stream(user, 101)
        self.assertTrue(ok2)
        self.assertIsNone(err2)
        self.assertEqual(pinned_id, 101)

    def test_live_proxy_consumer_bindings_and_failover_random_pinning(self):
        """
        Verify pre-imported consumer bindings (`from ..url_utils import ...`) are patched,
        `random` tie-breaker pins get_stream_info_for_switch to get_alternate_streams's profile,
        and stop() restores only Trimarr wrappers without clobbering third-party hooks.
        """
        self.plugin.stop(context={"reason": "reset"})
        url_utils = sys.modules["apps.proxy.live_proxy.url_utils"]

        def fake_get_alternate_streams(
            channel_id, current_stream_id=None, allowed_m3u_profiles=None, current_stream_info=None
        ):
            m3u_profiles = self.account.profiles.filter(is_active=True)
            default_profile = next((p for p in m3u_profiles if p.is_default), None)
            profiles = [default_profile] + [p for p in m3u_profiles if not p.is_default]
            return [{"stream_id": 77, "profile_id": profiles[0].id}]

        def fake_get_stream_info_for_switch(
            channel_id, target_stream_id=None, target_profile_id=None
        ):
            m3u_profiles = self.account.profiles.filter(is_active=True)
            default_profile = next((p for p in m3u_profiles if p.is_default), None)
            profiles = [default_profile] + [p for p in m3u_profiles if not p.is_default]
            return {
                "stream_id": target_stream_id,
                "m3u_profile_id": profiles[0].id,
            }

        url_utils.get_alternate_streams = fake_get_alternate_streams
        url_utils.get_stream_info_for_switch = fake_get_stream_info_for_switch
        for attr in (
            "_trimarr_orig_get_alternate_streams",
            "_trimarr_orig_get_stream_info_for_switch",
        ):
            if hasattr(url_utils, attr):
                delattr(url_utils, attr)

        mgr_mod = types.ModuleType("apps.proxy.live_proxy.input.manager")
        mgr_mod.get_alternate_streams = fake_get_alternate_streams
        mgr_mod.get_stream_info_for_switch = fake_get_stream_info_for_switch
        views_mod = types.ModuleType("apps.proxy.live_proxy.views")
        views_mod.get_stream_info_for_switch = fake_get_stream_info_for_switch
        views_mod.pick_stream_m3u_profile_id = url_utils.pick_stream_m3u_profile_id
        svc_mod = types.ModuleType("apps.proxy.live_proxy.services.channel_service")
        svc_mod.get_stream_info_for_switch = fake_get_stream_info_for_switch

        sys.modules["apps.proxy.live_proxy.input"] = types.ModuleType("apps.proxy.live_proxy.input")
        sys.modules["apps.proxy.live_proxy.input.manager"] = mgr_mod
        sys.modules["apps.proxy.live_proxy.views"] = views_mod
        sys.modules["apps.proxy.live_proxy.services"] = types.ModuleType("apps.proxy.live_proxy.services")
        sys.modules["apps.proxy.live_proxy.services.channel_service"] = svc_mod

        self.plugin = self.plugin_mod.Plugin()
        self.assertTrue(getattr(mgr_mod.get_alternate_streams, "_is_trimarr_patched", False))
        self.assertTrue(getattr(mgr_mod.get_stream_info_for_switch, "_is_trimarr_patched", False))
        self.assertTrue(getattr(views_mod.get_stream_info_for_switch, "_is_trimarr_patched", False))
        self.assertTrue(getattr(svc_mod.get_stream_info_for_switch, "_is_trimarr_patched", False))

        # Under random tie-breaker, switch lookup must reuse the profile chosen by get_alternate_streams
        self.plugin._cached_settings["tie_breaker"] = "random"
        for _ in range(25):
            alts = mgr_mod.get_alternate_streams("chan-uuid-1", 10)
            info = mgr_mod.get_stream_info_for_switch("chan-uuid-1", alts[0]["stream_id"])
            self.assertEqual(info["m3u_profile_id"], alts[0]["profile_id"])

        # A third-party hook chained on top must NOT be clobbered by stop()
        third_party_wrapper = lambda *a, **kw: "third_party"
        svc_mod.get_stream_info_for_switch = third_party_wrapper
        self.plugin.stop(context={"reason": "test_non_clobber"})
        self.assertIs(mgr_mod.get_alternate_streams, fake_get_alternate_streams)
        self.assertIs(mgr_mod.get_stream_info_for_switch, fake_get_stream_info_for_switch)
        self.assertIs(svc_mod.get_stream_info_for_switch, third_party_wrapper)

    def test_pick_stream_m3u_profile_id_reuses_active_preview_before_idle_profile(self):
        """Verify active reusable preview on a busier profile is joined instead of spawning a new preview."""
        url_utils = sys.modules["apps.proxy.live_proxy.url_utils"]
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 0)
        self.fake_redis.set("stream_profile:55:p101", "101")

        stream = SimpleNamespace(
            id=55,
            m3u_account=self.account,
            _scoped_preview_assignment_is_reusable=lambda rc, pid: pid == 101,
        )
        picked = url_utils.pick_stream_m3u_profile_id(stream)
        self.assertEqual(picked, 101)

    def test_deleted_plugin_config_fails_closed(self):
        """When PluginConfig is queryable and returns None (deleted in another worker), fail closed."""
        class FakePluginConfigModel:
            pass

        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.side_effect = (
            lambda **kw: FakeProfileQuerySet([], model=FakePluginConfigModel)
        )
        mock_models.PluginConfig = mock_plugin_config_cls
        sys.modules["apps.plugins.models"] = mock_models

        self.assertFalse(self.plugin.is_enabled())

        # Channel.get_stream must revert to linear failover when PluginConfig row is absent
        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)
        _, p1, _, _ = chan.get_stream()
        _, p2, _, _ = chan.get_stream()
        self.assertEqual([p1, p2], [101, 101])

    def test_redis_exception_in_queryset_iter_falls_back_gracefully(self):
        """Transient Redis ConnectionError/TimeoutError inside QuerySet.__iter__ must not crash stream selection."""
        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)

        # Simulate Redis raising on get while reserve_profile_slot still runs normally
        self.fake_redis.get_error = ConnectionError("redis down")
        with self.assertLogs(self.plugin_mod.logger, level="WARNING") as cm:
            _, p1, err, ok = chan.get_stream()
        self.assertTrue(ok)
        self.assertIsNone(err)
        self.assertEqual(p1, 101)
        self.assertTrue(any("Redis read error" in line for line in cm.output))

    def test_single_snapshot_redis_and_plugin_config_reads(self):
        """Verify real ServerGroup pool-helper path reads each profile/cred key once with zero extra logging reads."""
        class FakePluginConfigModel:
            pass

        mock_config = MagicMock()
        mock_config.enabled = True
        mock_config.settings = {
            "enabled": True,
            "tie_breaker": "default_first",
            "log_level": "standard",
        }
        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()
        mock_plugin_config_cls.objects.filter.side_effect = (
            lambda **kw: FakeProfileQuerySet([mock_config], model=FakePluginConfigModel)
        )
        mock_models.PluginConfig = mock_plugin_config_cls
        sys.modules["apps.plugins.models"] = mock_models

        conn_pool = sys.modules["apps.m3u.connection_pool"]
        fp_calls = []
        conn_pool.get_enforced_server_group_for_profile = lambda prof: SimpleNamespace(id=9)

        def fake_cred_key(prof, group):
            fp_calls.append(prof.id)
            return f"server_group_connections:{group.id}:fp_{prof.id}"

        conn_pool._credential_counter_key = fake_cred_key
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)
        self.fake_redis.set("server_group_connections:9:fp_101", 2)
        self.fake_redis.set("server_group_connections:9:fp_102", 0)
        self.fake_redis.set("server_group_connections:9:fp_103", 1)
        self.fake_redis.get_calls.clear()

        Channel = sys.modules["apps.channels.models"].Channel
        chan = Channel(self.account)
        with self.assertLogs(self.plugin_mod.logger, level="INFO") as cm:
            _, selected_id, _, _ = chan.get_stream()

        self.assertEqual(selected_id, 102)
        self.assertTrue(any("OVERRIDE default" in line for line in cm.output))
        # Exactly 1 fingerprint call per profile, 1 profile + 1 cred Redis get per profile
        self.assertEqual(sorted(fp_calls), [101, 102, 103])
        self.assertEqual(len(self.fake_redis.get_calls), 6)
        # Only 2 PluginConfig queries: entry hook is_enabled() + patched_iter snapshot
        self.assertEqual(mock_plugin_config_cls.objects.filter.call_count, 2)

    def test_timeshift_default_reserve_and_missing_stream_id(self):
        """Verify omitted reserve defaults to True and missing stream_id does not log false capacity exhaustion."""
        ts_views = sys.modules["apps.timeshift.views"]
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)

        # Omitted reserve defaults to True and reserves a slot on least-used profile (102)
        stream_ok = SimpleNamespace(m3u_account=self.account, custom_properties={"stream_id": 42})
        target, blocked = ts_views._prepare_catchup_stream_attempt(
            stream_ok, timestamp=1700000000, redis_client=self.fake_redis
        )
        self.assertFalse(blocked)
        self.assertIsNotNone(target)
        self.assertEqual(target.profile.id, 102)
        self.assertEqual(self.fake_redis.get("profile_connections:102"), "1")

        # Missing stream_id returns (None, False) with zero "all profiles at capacity" noise
        stream_missing = SimpleNamespace(m3u_account=self.account, custom_properties={})
        self.plugin._cached_settings["log_level"] = "verbose"
        with self.assertNoLogs(self.plugin_mod.logger, level="INFO"):
            target2, blocked2 = ts_views._prepare_catchup_stream_attempt(
                stream_missing, timestamp=1700000000, redis_client=self.fake_redis
            )
        self.assertIsNone(target2)
        self.assertFalse(blocked2)

    def test_vod_stale_sticky_and_capacity_race_advances_to_next_candidate(self):
        """
        Verify stale/inactive sticky VOD sessions reselect least-used, and a candidate
        filling up between snapshot and orig_get_m3u_profile advances to the next candidate
        instead of falling back to default_profile.
        """
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)

        # 1. Stale sticky session pointing to deleted/inactive profile 999 -> picks 102
        self.fake_redis.hset("vod_persistent_connection:stale-sess", "m3u_profile_id", "999")
        prof, _ = vod_views._get_m3u_profile(self.account, None, session_id="stale-sess")
        self.assertEqual(prof.id, 102)

        # 2. Capacity race: 102 fills right before orig_get_m3u_profile checks it -> must pick 103 (NOT 101)
        self.plugin.stop(context={"reason": "reset"})
        orig_vod = vod_views._trimarr_orig_get_m3u_profile
        race_fired = {"done": False}

        def racing_orig(m3u_account, profile_id, session_id=None, restrict_to_profile_ids=None):
            if profile_id == 102 and not race_fired["done"]:
                race_fired["done"] = True
                self.fake_redis.set("profile_connections:102", 3)
            return orig_vod(
                m3u_account,
                profile_id,
                session_id=session_id,
                restrict_to_profile_ids=restrict_to_profile_ids,
            )

        vod_views._get_m3u_profile = racing_orig
        delattr(vod_views, "_trimarr_orig_get_m3u_profile")
        self.plugin = self.plugin_mod.Plugin()

        prof2, _ = vod_views._get_m3u_profile(self.account, None, session_id="race-sess")
        self.assertTrue(race_fired["done"])
        self.assertEqual(prof2.id, 103)

    def test_status_check_partial_hooks_and_inspect_profiles_edge_cases(self):
        """Verify partial hook reporting, Redis-down warning, and missing default handling in actions."""
        # Break one hook target -> status_check must report partial and is_hooked=False
        channels_mod = sys.modules["apps.channels.models"]
        orig_stream_gs = channels_mod.Stream.get_stream
        channels_mod.Stream.get_stream = lambda self, requester=None, preferred_profile_id=None: None
        try:
            res = self.plugin.run("status_check", {}, {})
            self.assertEqual(res["status"], "partial")
            self.assertFalse(res["is_hooked"])
            self.assertFalse(res["hook_states"]["channels"])
            self.assertIn("Celery worker", res["message"])
        finally:
            channels_mod.Stream.get_stream = orig_stream_gs

        # inspect_profiles with no active default profile -> next_profile_id is None
        self.prof1.is_default = False
        inspect_no_def = self.plugin.run("inspect_profiles", {}, {})
        self.assertEqual(inspect_no_def["status"], "ok")
        self.assertFalse(inspect_no_def["accounts"][0]["has_active_default"])
        self.assertIsNone(inspect_no_def["accounts"][0]["next_profile_id"])
        self.assertIn("no active default profile", inspect_no_def["message"])

        # inspect_profiles with Redis unavailable -> partial status + warning
        self.prof1.is_default = True
        sys.modules["core.utils"].RedisClient.get_client.return_value = None
        inspect_no_redis = self.plugin.run("inspect_profiles", {}, {})
        self.assertEqual(inspect_no_redis["status"], "partial")
        self.assertFalse(inspect_no_redis["redis_available"])
        self.assertIn("Redis unavailable", inspect_no_redis["message"])

    def test_dispatcharr_signature_contract_parity(self):
        """Verify Trimarr hook expectations match Dispatcharr source signatures via AST when sibling repo exists."""
        dispatcharr_root = os.path.abspath(
            os.path.join(os.path.dirname(__file__), "..", "..", "Dispatcharr")
        )
        if not os.path.isdir(dispatcharr_root):
            self.skipTest("Sibling ../Dispatcharr checkout not present")

        def find_signature(rel_path, func_name, class_name=None):
            full_path = os.path.join(dispatcharr_root, rel_path)
            with open(full_path, "r", encoding="utf-8") as fh:
                tree = ast.parse(fh.read(), filename=full_path)
            nodes = tree.body
            if class_name:
                cls = next(
                    (n for n in nodes if isinstance(n, ast.ClassDef) and n.name == class_name),
                    None,
                )
                self.assertIsNotNone(cls, f"Class {class_name} not found in {rel_path}")
                nodes = cls.body
            fn = next(
                (n for n in nodes if isinstance(n, ast.FunctionDef) and n.name == func_name),
                None,
            )
            self.assertIsNotNone(fn, f"Function {func_name} not found in {rel_path}")
            pos_args = [a.arg for a in fn.args.args]
            kwonly_args = [a.arg for a in fn.args.kwonlyargs]
            kwonly_defaults = {
                a.arg: (ast.literal_eval(d) if d is not None else None)
                for a, d in zip(fn.args.kwonlyargs, fn.args.kw_defaults)
                if d is not None
            }
            return pos_args, kwonly_args, kwonly_defaults

        pos, kwonly, kwdef = find_signature("apps/channels/models.py", "get_stream", "Channel")
        self.assertEqual(pos, ["self", "requester", "allowed_m3u_profiles"])
        self.assertEqual(kwonly, [])

        pos, kwonly, _ = find_signature("apps/channels/models.py", "get_stream", "Stream")
        self.assertEqual(pos, ["self", "requester", "preferred_profile_id"])
        self.assertEqual(kwonly, [])

        pos, kwonly, _ = find_signature("apps/proxy/live_proxy/url_utils.py", "pick_stream_m3u_profile_id")
        self.assertEqual(pos, ["stream", "allowed_m3u_profiles"])

        pos, kwonly, _ = find_signature("apps/proxy/live_proxy/url_utils.py", "get_stream_info_for_switch")
        self.assertEqual(pos, ["channel_id", "target_stream_id", "target_profile_id"])

        pos, kwonly, _ = find_signature("apps/proxy/live_proxy/url_utils.py", "get_alternate_streams")
        self.assertEqual(
            pos,
            ["channel_id", "current_stream_id", "allowed_m3u_profiles", "current_stream_info"],
        )

        pos, kwonly, _ = find_signature("apps/proxy/vod_proxy/views.py", "_get_m3u_profile")
        self.assertEqual(
            pos,
            ["m3u_account", "profile_id", "session_id", "restrict_to_profile_ids"],
        )

        pos, kwonly, kwdef = find_signature("apps/timeshift/views.py", "_prepare_catchup_stream_attempt")
        self.assertEqual(pos, ["catchup_stream"])
        self.assertEqual(kwonly, ["timestamp", "redis_client", "reserve", "profile"])
        self.assertEqual(kwdef.get("reserve"), True)

        pos, kwonly, _ = find_signature("apps/m3u/utils.py", "get_allowed_m3u_profiles")
        self.assertEqual(pos, ["user"])

        # Verify proxy_internals does not require a Dispatcharr restart
        cap_path = os.path.join(dispatcharr_root, "apps/plugins/capabilities.py")
        with open(cap_path, "r", encoding="utf-8") as fh:
            cap_tree = ast.parse(fh.read(), filename=cap_path)
        known_caps_node = None
        for node in cap_tree.body:
            if isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                if node.target.id == "KNOWN_CAPABILITIES":
                    known_caps_node = node.value
                    break
            elif isinstance(node, ast.Assign):
                if any(isinstance(t, ast.Name) and t.id == "KNOWN_CAPABILITIES" for t in node.targets):
                    known_caps_node = node.value
                    break
        self.assertIsNotNone(known_caps_node, "KNOWN_CAPABILITIES not found in capabilities.py")
        known_caps = ast.literal_eval(known_caps_node)
        self.assertIn("proxy_internals", known_caps)
        self.assertIs(known_caps["proxy_internals"].get("requires_restart"), False)

        # Verify every top-level url_utils consumer import is covered by _LIVE_PROXY_CONSUMER_BINDINGS
        hooked_url_utils_fns = {
            "pick_stream_m3u_profile_id",
            "get_stream_info_for_switch",
            "get_alternate_streams",
        }
        bindings_map = {
            mod_path: set(fn_names)
            for mod_path, fn_names in self.plugin_mod._LIVE_PROXY_CONSUMER_BINDINGS
        }
        consumer_files = (
            ("apps.proxy.live_proxy.input.manager", "apps/proxy/live_proxy/input/manager.py"),
            ("apps.proxy.live_proxy.views", "apps/proxy/live_proxy/views.py"),
            (
                "apps.proxy.live_proxy.services.channel_service",
                "apps/proxy/live_proxy/services/channel_service.py",
            ),
        )
        for mod_path, rel_path in consumer_files:
            full_path = os.path.join(dispatcharr_root, rel_path)
            with open(full_path, "r", encoding="utf-8") as fh:
                tree = ast.parse(fh.read(), filename=full_path)
            imported = set()
            for node in tree.body:
                if isinstance(node, ast.ImportFrom) and node.module == "url_utils" and node.level in (1, 2):
                    for alias in node.names:
                        if alias.name in hooked_url_utils_fns:
                            imported.add(alias.name)
            self.assertTrue(
                imported.issubset(bindings_map.get(mod_path, set())),
                f"Unhooked top-level url_utils imports in {rel_path}: {imported - bindings_map.get(mod_path, set())}",
            )

        # Verify _select_catchup_redirect_url exists in timeshift views
        ts_path = os.path.join(dispatcharr_root, "apps/timeshift/views.py")
        with open(ts_path, "r", encoding="utf-8") as fh:
            ts_tree = ast.parse(fh.read(), filename=ts_path)
        self.assertTrue(
            any(
                isinstance(n, ast.FunctionDef) and n.name == "_select_catchup_redirect_url"
                for n in ts_tree.body
            ),
            "_select_catchup_redirect_url not found in apps/timeshift/views.py",
        )

    def test_sibling_worker_unload_auto_restores_hooks_without_stop(self):
        """Dropping Plugin from registry (no stop() called) auto-restores all hooks and stops DB queries."""
        self.plugin.stop(context={"reason": "reset"})
        self.plugin = None

        qs_cls = sys.modules["django.db.models.query"].QuerySet
        channels_mod = sys.modules["apps.channels.models"]
        url_utils = sys.modules["apps.proxy.live_proxy.url_utils"]
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        ts_views = sys.modules["apps.timeshift.views"]
        m3u_utils = sys.modules["apps.m3u.utils"]

        orig_iter = qs_cls.__iter__
        orig_ch_gs = channels_mod.Channel.get_stream
        orig_st_gs = channels_mod.Stream.get_stream
        orig_pick = url_utils.pick_stream_m3u_profile_id
        orig_switch = url_utils.get_stream_info_for_switch
        orig_alts = url_utils.get_alternate_streams
        orig_vod = vod_views._get_m3u_profile
        orig_ts = ts_views._prepare_catchup_stream_attempt
        orig_allowed = m3u_utils.get_allowed_m3u_profiles

        class FakePluginConfigModel:
            pass

        filter_calls = []
        mock_models = types.ModuleType("apps.plugins.models")
        mock_plugin_config_cls = MagicMock()

        def count_filter(**kw):
            filter_calls.append(kw)
            return FakeProfileQuerySet([], model=FakePluginConfigModel)

        mock_plugin_config_cls.objects.filter.side_effect = count_filter
        mock_models.PluginConfig = mock_plugin_config_cls
        sys.modules["apps.plugins.models"] = mock_models

        # Simulate PluginManager._registry as the sole strong owner
        registry = {"trimarr": self.plugin_mod.Plugin()}
        # Simulate late-imported consumer module binding directly to patched url_utils
        late_views = types.ModuleType("apps.proxy.live_proxy.views")
        late_views.get_stream_info_for_switch = url_utils.get_stream_info_for_switch
        late_views.pick_stream_m3u_profile_id = url_utils.pick_stream_m3u_profile_id
        sys.modules["apps.proxy.live_proxy.views"] = late_views

        self.assertTrue(getattr(qs_cls.__iter__, "_is_trimarr_patched", False))
        self.assertTrue(getattr(late_views.get_stream_info_for_switch, "_is_trimarr_patched", False))

        # Unload without calling stop()
        registry.clear()
        gc.collect()

        self.assertIsNone(self.plugin_mod.ACTIVE_PLUGIN)
        self.assertIs(qs_cls.__iter__, orig_iter)
        self.assertIs(channels_mod.Channel.get_stream, orig_ch_gs)
        self.assertIs(channels_mod.Stream.get_stream, orig_st_gs)
        self.assertIs(url_utils.pick_stream_m3u_profile_id, orig_pick)
        self.assertIs(url_utils.get_stream_info_for_switch, orig_switch)
        self.assertIs(url_utils.get_alternate_streams, orig_alts)
        self.assertIs(late_views.get_stream_info_for_switch, orig_switch)
        self.assertIs(late_views.pick_stream_m3u_profile_id, orig_pick)
        self.assertIs(vod_views._get_m3u_profile, orig_vod)
        self.assertIs(ts_views._prepare_catchup_stream_attempt, orig_ts)
        self.assertIs(m3u_utils.get_allowed_m3u_profiles, orig_allowed)

        for fn in (
            qs_cls.__iter__,
            channels_mod.Channel.get_stream,
            channels_mod.Stream.get_stream,
            url_utils.pick_stream_m3u_profile_id,
            url_utils.get_stream_info_for_switch,
            url_utils.get_alternate_streams,
            late_views.get_stream_info_for_switch,
            late_views.pick_stream_m3u_profile_id,
            vod_views._get_m3u_profile,
            ts_views._prepare_catchup_stream_attempt,
            m3u_utils.get_allowed_m3u_profiles,
        ):
            self.assertFalse(getattr(fn, "_is_trimarr_patched", False))

        # Zero DB queries after unload, and linear default order restored
        filter_calls.clear()
        self.fake_redis.set("profile_connections:101", 0)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 0)

        chan = channels_mod.Channel(self.account)
        _, p1, _, _ = chan.get_stream()
        _, p2, _, _ = chan.get_stream()
        self.assertEqual([p1, p2], [101, 101])

        # 101 is now at 2/3 while 102 and 103 are at 0/3; default linear order still picks 101
        vod_prof, _ = vod_views._get_m3u_profile(self.account, None, session_id="s1")
        self.assertEqual(vod_prof.id, 101)

        catchup_stream = SimpleNamespace(
            m3u_account=self.account, custom_properties={"stream_id": 99}
        )
        ts_target, _ = ts_views._prepare_catchup_stream_attempt(
            catchup_stream, timestamp=1700000000, redis_client=self.fake_redis, reserve=False
        )
        self.assertEqual(ts_target.profile.id, 101)

        allowed = m3u_utils.get_allowed_m3u_profiles(user=SimpleNamespace())
        self.assertEqual([p.id for p in allowed[10]], [101, 102, 103])
        self.assertEqual(filter_calls, [])

    def test_late_imported_consumer_bindings_restored_on_stop(self):
        """Consumer modules imported after Plugin.__init__() must still be restored on stop()."""
        self.plugin.stop(context={"reason": "reset"})
        for mod_path in (
            "apps.proxy.live_proxy.views",
            "apps.proxy.live_proxy.input.manager",
            "apps.proxy.live_proxy.services.channel_service",
        ):
            sys.modules.pop(mod_path, None)

        url_utils = sys.modules["apps.proxy.live_proxy.url_utils"]
        orig_pick = url_utils.pick_stream_m3u_profile_id
        orig_switch = url_utils.get_stream_info_for_switch
        orig_alts = url_utils.get_alternate_streams

        self.plugin = self.plugin_mod.Plugin()

        # Simulate late imports binding directly to Trimarr's wrappers without _trimarr_orig_*
        views_mod = types.ModuleType("apps.proxy.live_proxy.views")
        views_mod.get_stream_info_for_switch = url_utils.get_stream_info_for_switch
        views_mod.pick_stream_m3u_profile_id = url_utils.pick_stream_m3u_profile_id
        mgr_mod = types.ModuleType("apps.proxy.live_proxy.input.manager")
        mgr_mod.get_alternate_streams = url_utils.get_alternate_streams
        mgr_mod.get_stream_info_for_switch = url_utils.get_stream_info_for_switch
        svc_mod = types.ModuleType("apps.proxy.live_proxy.services.channel_service")
        svc_mod.get_stream_info_for_switch = url_utils.get_stream_info_for_switch

        sys.modules["apps.proxy.live_proxy.views"] = views_mod
        sys.modules["apps.proxy.live_proxy.input.manager"] = mgr_mod
        sys.modules["apps.proxy.live_proxy.services.channel_service"] = svc_mod

        self.assertFalse(hasattr(views_mod, "_trimarr_orig_get_stream_info_for_switch"))
        self.plugin.stop(context={"reason": "late_consumer_stop"})

        self.assertIs(views_mod.get_stream_info_for_switch, orig_switch)
        self.assertIs(views_mod.pick_stream_m3u_profile_id, orig_pick)
        self.assertIs(mgr_mod.get_alternate_streams, orig_alts)
        self.assertIs(mgr_mod.get_stream_info_for_switch, orig_switch)
        self.assertIs(svc_mod.get_stream_info_for_switch, orig_switch)

    def test_hot_update_across_reimported_modules_without_stop(self):
        """Hot-reloading into a brand-new module object must hand off hooks cleanly without double-wrapping."""
        self.plugin.stop(context={"reason": "reset"})
        self.plugin = None

        plugin_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "plugin.py"
        )
        old_mod_name = "_trimarr_hot_update_old"
        new_mod_name = "_trimarr_hot_update_new"

        qs_cls = sys.modules["django.db.models.query"].QuerySet
        channels_mod = sys.modules["apps.channels.models"]
        url_utils = sys.modules["apps.proxy.live_proxy.url_utils"]
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        ts_views = sys.modules["apps.timeshift.views"]
        m3u_utils = sys.modules["apps.m3u.utils"]

        orig_iter = qs_cls.__iter__
        orig_ch_gs = channels_mod.Channel.get_stream
        orig_st_gs = channels_mod.Stream.get_stream
        orig_pick = url_utils.pick_stream_m3u_profile_id
        orig_switch = url_utils.get_stream_info_for_switch
        orig_alts = url_utils.get_alternate_streams
        orig_vod = vod_views._get_m3u_profile
        orig_ts = ts_views._prepare_catchup_stream_attempt
        orig_allowed = m3u_utils.get_allowed_m3u_profiles

        def load_fresh(mod_name):
            spec = importlib.util.spec_from_file_location(mod_name, plugin_path)
            mod = importlib.util.module_from_spec(spec)
            sys.modules[mod_name] = mod
            spec.loader.exec_module(mod)
            return mod

        inst_new = None
        try:
            mod_old = load_fresh(old_mod_name)
            inst_old = mod_old.Plugin()

            # Simulate live_proxy consumer bound to old module
            mgr_mod = types.ModuleType("apps.proxy.live_proxy.input.manager")
            mgr_mod.get_alternate_streams = url_utils.get_alternate_streams
            mgr_mod.get_stream_info_for_switch = url_utils.get_stream_info_for_switch
            sys.modules["apps.proxy.live_proxy.input.manager"] = mgr_mod

            # Load new module and instantiate without calling inst_old.stop()
            mod_new = load_fresh(new_mod_name)
            inst_new = mod_new.Plugin()

            # No double-wrapping: _trimarr_prev_fn must be the true original Dispatcharr function
            self.assertIs(qs_cls.__iter__._trimarr_prev_fn, orig_iter)
            self.assertIs(channels_mod.Channel.get_stream._trimarr_prev_fn, orig_ch_gs)
            self.assertIs(channels_mod.Stream.get_stream._trimarr_prev_fn, orig_st_gs)
            self.assertIs(url_utils.pick_stream_m3u_profile_id._trimarr_prev_fn, orig_pick)
            self.assertIs(url_utils.get_stream_info_for_switch._trimarr_prev_fn, orig_switch)
            self.assertIs(url_utils.get_alternate_streams._trimarr_prev_fn, orig_alts)
            self.assertIs(vod_views._get_m3u_profile._trimarr_prev_fn, orig_vod)
            self.assertIs(ts_views._prepare_catchup_stream_attempt._trimarr_prev_fn, orig_ts)
            self.assertIs(m3u_utils.get_allowed_m3u_profiles._trimarr_prev_fn, orig_allowed)

            status = inst_new.run("status_check", {}, {})
            self.assertEqual(status["status"], "ok")
            self.assertEqual(status["version"], inst_new.version)
            self.assertTrue(status["is_hooked"])

            # Drop old instance and module -> old finalizer must NOT touch new hooks
            del inst_old, mod_old
            sys.modules.pop(old_mod_name, None)
            gc.collect()

            status_after = inst_new.run("status_check", {}, {})
            self.assertEqual(status_after["status"], "ok")
            self.assertTrue(status_after["is_hooked"])

            # End-to-end balancing still works across all subsystems
            self.fake_redis.set("profile_connections:101", 2)
            self.fake_redis.set("profile_connections:102", 0)
            self.fake_redis.set("profile_connections:103", 1)

            chan = channels_mod.Channel(self.account)
            _, live_pid, _, _ = chan.get_stream()
            self.assertEqual(live_pid, 102)

            # After reserving 102 (counts: 101=2, 102=1, 103=1), bump 102 so 103 is strictly least-used
            self.fake_redis.set("profile_connections:102", 2)
            self.fake_redis.set("profile_connections:103", 0)
            vod_prof, _ = vod_views._get_m3u_profile(self.account, None, session_id="hot-sess")
            self.assertEqual(vod_prof.id, 103)

            catchup_stream = SimpleNamespace(
                m3u_account=self.account, custom_properties={"stream_id": 7}
            )
            ts_target, _ = ts_views._prepare_catchup_stream_attempt(
                catchup_stream, timestamp=1700000000, redis_client=self.fake_redis, reserve=False
            )
            self.assertEqual(ts_target.profile.id, 103)

            allowed = m3u_utils.get_allowed_m3u_profiles(user=SimpleNamespace())
            self.assertEqual([p.id for p in allowed[10]], [103, 101, 102])

            inst_new.stop(context={"reason": "hot_update_done"})
            inst_new = None
            self.assertIs(qs_cls.__iter__, orig_iter)
            self.assertIs(channels_mod.Channel.get_stream, orig_ch_gs)
            self.assertIs(channels_mod.Stream.get_stream, orig_st_gs)
            self.assertIs(url_utils.pick_stream_m3u_profile_id, orig_pick)
            self.assertIs(url_utils.get_stream_info_for_switch, orig_switch)
            self.assertIs(url_utils.get_alternate_streams, orig_alts)
            self.assertIs(mgr_mod.get_alternate_streams, orig_alts)
            self.assertIs(mgr_mod.get_stream_info_for_switch, orig_switch)
            self.assertIs(vod_views._get_m3u_profile, orig_vod)
            self.assertIs(ts_views._prepare_catchup_stream_attempt, orig_ts)
            self.assertIs(m3u_utils.get_allowed_m3u_profiles, orig_allowed)
        finally:
            if inst_new is not None:
                inst_new.stop(context={"reason": "cleanup"})
            sys.modules.pop(old_mod_name, None)
            sys.modules.pop(new_mod_name, None)

    def test_hot_upgrade_from_legacy_wrappers_and_third_party_stacking(self):
        """Upgrading from legacy wrappers avoids double-wrapping, and third-party hooks are preserved."""
        self.plugin.stop(context={"reason": "reset"})
        self.plugin = None

        channels_mod = sys.modules["apps.channels.models"]
        orig_ch_gs = channels_mod.Channel.get_stream

        # 1. Simulate legacy v1.2.1 wrapper (_is_trimarr_patched=True, no token/prev_fn)
        def legacy_wrapper(ch_self, *args, **kwargs):
            return orig_ch_gs(ch_self, *args, **kwargs)

        legacy_wrapper._is_trimarr_patched = True
        channels_mod.Channel._trimarr_orig_get_stream = orig_ch_gs
        channels_mod.Channel.get_stream = legacy_wrapper

        p1 = self.plugin_mod.Plugin()
        self.assertIs(channels_mod.Channel.get_stream._trimarr_prev_fn, orig_ch_gs)

        # 2. Stack a third-party wrapper on top of Trimarr's Channel.get_stream
        prev_trimarr = channels_mod.Channel.get_stream
        tp_calls = []

        def third_party_wrapper(ch_self, *args, _prev=prev_trimarr, **kwargs):
            tp_calls.append("called")
            return _prev(ch_self, *args, **kwargs)

        channels_mod.Channel.get_stream = third_party_wrapper

        # Hot reload without p1.stop(): p2 must wrap third_party_wrapper
        p2 = self.plugin_mod.Plugin()
        self.assertIs(channels_mod.Channel.get_stream._trimarr_prev_fn, third_party_wrapper)

        # Finalize p1: must not clobber p2 or third_party_wrapper
        del p1
        gc.collect()

        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)

        chan = channels_mod.Channel(self.account)
        _, selected_id, _, _ = chan.get_stream()
        self.assertEqual(selected_id, 102)
        self.assertEqual(tp_calls, ["called"])

        # Stopping p2 must restore third_party_wrapper cleanly
        p2.stop(context={"reason": "stack_test"})
        self.assertIs(channels_mod.Channel.get_stream, third_party_wrapper)

    def test_concurrent_stop_mid_selection_no_attribute_error(self):
        """Stopping Trimarr mid-selection must not raise AttributeError from ACTIVE_PLUGIN turning None."""
        channels_mod = sys.modules["apps.channels.models"]
        vod_views = sys.modules["apps.proxy.vod_proxy.views"]
        orig_get = self.fake_redis.get
        state = {"fired": False, "plugin": self.plugin}

        def stop_on_first_get(key):
            if not state["fired"]:
                state["fired"] = True
                state["plugin"].stop(context={"reason": "concurrent_stop"})
            return orig_get(key)

        self.fake_redis.get = stop_on_first_get

        # 1. Live Channel.get_stream mid-selection stop
        self.fake_redis.set("profile_connections:101", 2)
        self.fake_redis.set("profile_connections:102", 0)
        self.fake_redis.set("profile_connections:103", 1)
        chan = channels_mod.Channel(self.account)
        _, live_pid, err, ok = chan.get_stream()
        self.assertTrue(state["fired"])
        self.assertTrue(ok)
        self.assertIsNone(err)
        self.assertIn(live_pid, (101, 102, 103))

        # 2. VOD _get_m3u_profile mid-selection stop
        self.plugin = self.plugin_mod.Plugin()
        state["plugin"] = self.plugin
        state["fired"] = False
        vod_res = vod_views._get_m3u_profile(self.account, None, session_id="race-stop")
        self.assertTrue(state["fired"])
        self.assertIsNotNone(vod_res)
        self.assertIn(vod_res[0].id, (101, 102, 103))


if __name__ == "__main__":
    unittest.main()
