"""AimDK 3.3 回执、定位与运控轮询。仅内存传输，不访问设备。"""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from adapters import (
    A3UMotionAdapter, A3UNavAdapter, AimDKRpcClient, RpcResponse, build_adapters_from_site_config,
)
from contracts.models import NavTaskState
from orchestrator import load_site_config
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL

MOTION = "MotionControlAction_MOTION"
PASSIVE = "MotionControlAction_PASSIVE"
SUCCESS = "CommonState_SUCCESS"
FAILURES = ("CommonState_FAILURE", "CommonState_FAILED")


class Device:
    now = 100.0
    action = MOTION
    state = SUCCESS
    task = 31
    observed_task = 31

    def __init__(self):
        self.calls = []
        self.client = AimDKRpcClient(transport=self)

    def __call__(self, method, url, payload, timeout):
        op = url.rsplit("/", 1)[-1]
        self.calls.append((op, payload.copy()))
        if op == "ActionGetState":
            data = {"task_id": self.observed_task, "state": NavTaskState.RUNNING.value}
        elif op == "GetAction":
            data = {"info": {"current_action": self.action}}
        else:
            data = {"state": self.state, "task_id": self.task}
        return RpcResponse(True, 200, data)

    def nav(self, **kwargs):
        return A3UNavAdapter(rpc_client=self.client, monotonic_fn=lambda: self.now, **kwargs)

    def motion(self):
        return A3UMotionAdapter(rpc_client=self.client, monotonic_fn=lambda: self.now,
                                require_motion_mode_for_health=True)


@pytest.mark.parametrize("state", FAILURES)
@pytest.mark.parametrize("op", ["goal", "pose", "resume"])
def test_explicit_rejection_is_settled(state, op):
    d = Device()
    d.state = state
    nav = d.nav()
    if op == "resume":
        assert nav.resume_task("31") is False
    elif op == "goal":
        assert nav.navigate_to_goal(2, 201) == (False, "")
    else:
        assert nav.navigate_to_pose2d(2, 1, 2, 0, 31) == (False, "")
    assert nav.get_pending_unknown_nav() is None and nav.health_check()
    d.state = SUCCESS
    assert nav.navigate_to_goal(2, 202) == (True, "31")


@pytest.mark.parametrize("state", [SUCCESS, *FAILURES, "unknown"])
@pytest.mark.parametrize("task", [32, None, False])
def test_explicit_task_must_match_even_on_failure(state, task):
    d = Device()
    d.task, d.state = task, state
    nav = d.nav()
    assert nav.navigate_to_goal(2, 201, 31) == (True, "")
    assert nav.get_pending_unknown_nav()["requested_task_id"] == 31
    assert not nav.health_check() and nav.navigate_to_goal(2, 202) == (True, "")
    assert len(d.calls) == 1
    other = d.nav()
    assert not other.resume_task("31") and not other.health_check()
    assert len(d.calls) == 2


@pytest.mark.parametrize("op", ["goal", "pose", "resume"])
def test_acceptance_invalidates_even_a_reused_running_id(op):
    d = Device()
    nav = d.nav()
    assert nav.get_task_state("31") is NavTaskState.RUNNING
    if op == "goal":
        assert nav.navigate_to_goal(2, 201) == (True, "31")
    elif op == "pose":
        assert nav.navigate_to_pose2d(2, 1, 2, 0) == (True, "31")
    else:
        assert nav.resume_task("31")
    assert nav.get_task_state("31") is NavTaskState.UNDEFINED
    assert len(d.calls) == 2
    d.now += 1.25
    d.observed_task = 99
    assert nav.get_task_state("31") is NavTaskState.UNDEFINED
    assert nav.get_task_state("31") is NavTaskState.UNDEFINED
    d.now += 1.25
    d.observed_task = "31"
    assert nav.get_task_state("31") is NavTaskState.RUNNING
    assert len(d.calls) == 4 and d.calls[-1] == ("ActionGetState", {"task_id": 31})


def test_fresh_nav_shares_window_with_cached_reads_health_and_other_instances():
    d = Device()
    nav, other = d.nav(), d.nav()
    assert nav.get_task_state("31") is NavTaskState.RUNNING
    d.now += 0.5
    assert nav.get_fresh_task_state("31") is NavTaskState.UNDEFINED
    assert nav.get_task_state("31") is NavTaskState.RUNNING
    assert other.get_fresh_task_state("31") is NavTaskState.UNDEFINED
    assert not other.health_check()
    assert len(d.calls) == 1

    d.now += 0.75
    assert other.health_check()
    assert nav.get_fresh_task_state("31") is NavTaskState.UNDEFINED
    d.now += 1.25
    assert nav.get_fresh_task_state("32") is NavTaskState.UNDEFINED
    d.now += 1.25
    d.observed_task = 32
    assert nav.get_fresh_task_state("32") is NavTaskState.RUNNING
    assert nav.get_task_state("32") is NavTaskState.RUNNING
    assert nav.get_fresh_task_state("32") is NavTaskState.UNDEFINED
    assert not other.health_check()
    assert d.calls == [("ActionGetState", {"task_id": n}) for n in (31, 0, 32, 32)]


@pytest.mark.parametrize("reply_id", [None, 32])
def test_fresh_nav_requires_matching_reply_even_with_running_cache(reply_id):
    d = Device()
    nav = d.nav()
    assert nav.get_fresh_task_state("31") is NavTaskState.RUNNING
    d.now += 1.25
    d.observed_task = reply_id
    assert nav.get_fresh_task_state("31") is NavTaskState.UNDEFINED
    assert nav.get_task_state("31") is NavTaskState.RUNNING
    assert len(d.calls) == 2


@pytest.mark.parametrize("invalidate", ["pause", "new_poll", "other_instance"])
def test_fresh_nav_invalidated_reply_never_confirms_a_cached_state(invalidate):
    entered, finish = Event(), Event()

    class SlowDevice(Device):
        def __call__(self, *args):
            reply = super().__call__(*args)
            if len(self.calls) == 1:
                entered.set()
                assert finish.wait(5)
            return reply

    d = SlowDevice()
    nav = d.nav()
    with ThreadPoolExecutor(1) as pool:
        old = pool.submit(nav.get_fresh_task_state, "31")
        try:
            assert entered.wait(3)
            if invalidate == "pause":
                assert nav.pause_task("31")
                expected = NavTaskState.PAUSED
            else:
                d.now += 1.25
                reader = nav if invalidate == "new_poll" else d.nav()
                assert reader.get_task_state("31") is NavTaskState.RUNNING
                expected = NavTaskState.RUNNING if reader is nav else NavTaskState.UNDEFINED
        finally:
            finish.set()
        assert old.result(2) is NavTaskState.UNDEFINED
    assert nav.get_task_state("31") is expected
    assert len(d.calls) == 2


def test_health_probe_cannot_confirm_new_task():
    d = Device()
    nav = d.nav()
    assert nav.health_check()
    assert nav.navigate_to_goal(2, 201) == (True, "31")
    assert nav.get_task_state("31") is NavTaskState.UNDEFINED
    assert [op for op, _ in d.calls] == ["ActionGetState", "PlanningNaviToGoal"]


def test_mc_shared_gate_never_reuses_motion_for_patrol():
    d = Device()
    a, b = d.motion(), d.motion()
    assert a.health_check()
    d.action = PASSIVE
    assert a.health_check()
    assert [a.get_motion_control_action() for _ in range(3)] == ["", "", ""]
    assert not b.health_check()
    d.now += 4.999
    assert b.get_motion_control_action() == "" and len(d.calls) == 1
    d.now = 105
    assert b.get_motion_control_action() == PASSIVE
    assert not a.health_check() and not b.health_check()
    d.now += 5
    d.action = None
    assert not b.health_check()
    assert not a.get_motion_control_action()
    assert d.calls == [("GetAction", {})] * 3


def test_mc_late_result_and_concurrent_read_cannot_authorize_patrol():
    entered, finish = Event(), Event()

    class SlowDevice(Device):
        def __call__(self, *args):
            result = super().__call__(*args)
            if len(self.calls) == 1:
                entered.set()
                assert finish.wait(3)
            return result

    d = SlowDevice()
    a, b = d.motion(), d.motion()
    with ThreadPoolExecutor(2) as pool:
        pending = pool.submit(a.get_motion_control_action)
        try:
            assert entered.wait(2)
            assert pool.submit(a.get_motion_control_action).result(1) == ""
            d.now += 5
            d.action = PASSIVE
            assert b.get_motion_control_action() == PASSIVE
        finally:
            finish.set()
        assert pending.result(1) == ""
    assert not a.health_check() and len(d.calls) == 2


@pytest.mark.parametrize("site,map_id,target", [(SITE_1F_RAMP, 2, 201), (SITE_8F_HALL, 1, 101)])
def test_hardware_factory_requires_live_proof_and_rechecks_before_planning(site, map_id, target):
    d = Device()
    cfg = load_site_config(site).model_copy(update={"mode": "hardware"})
    nav = build_adapters_from_site_config(cfg, rpc_client=d.client).nav_port
    assert nav.get_localization_proof() is None
    assert nav.navigate_to_goal(map_id, target) == (False, "")
    assert nav.navigate_to_pose2d(map_id, 1, 2, 0) == (False, "")
    assert d.calls == []
    from adapters.a3u_nav import NavLocalizationProof

    proof = NavLocalizationProof(localized=True, site_id=cfg.site_id, map_id=map_id,
                                 source="memory_test", observed_at_ms=100_000, max_age_ms=300)
    nav = build_adapters_from_site_config(
        cfg, rpc_client=d.client, localization_provider=lambda: proof,
        localization_now_ms=lambda: int(d.now * 1000),
    ).nav_port
    assert nav.get_localization_proof() == proof
    assert nav.navigate_to_goal(3, target) == (False, "")
    d.now += 1
    assert nav.navigate_to_goal(map_id, target) == (False, "")
    assert not d.calls
    d.now = 100
    assert nav.navigate_to_goal(map_id, target) == (True, "31")
    assert len(d.calls) == 1


@pytest.mark.parametrize("change", [
    {"localized": False}, {"site_id": "other"}, {"site_id": ""}, {"source": " "},
    {"map_id": 3}, {"observed_at_ms": 89_999}, {"observed_at_ms": 101_001},
    {"observed_at_ms": 99_899, "max_age_ms": 100}, {"max_age_ms": 10_001},
])
def test_invalid_localization_rejected(change):
    from adapters.a3u_nav import NavLocalizationProof

    d = Device()
    data = dict(localized=True, site_id="1f", map_id=2, source="memory_test",
                observed_at_ms=100_000, max_age_ms=10_000)
    proof = NavLocalizationProof(**{**data, **change})
    nav = d.nav(site_id="1f", expected_map_id=2, localization_provider=lambda: proof,
                localization_now_ms=lambda: 100_000)
    assert nav.get_localization_proof() is None
    assert nav.navigate_to_goal(2, 201) == (False, "") and not d.calls


def test_no_cached_localization_after_loss_or_provider_error():
    from adapters.a3u_nav import NavLocalizationProof

    d = Device()
    proofs = iter([NavLocalizationProof(localized=True, site_id="1f", map_id=2,
                                       source="memory_test", observed_at_ms=90_000),
                   None, {"localized": True}])
    nav = d.nav(site_id="1f", expected_map_id=2, localization_provider=lambda: next(proofs),
                localization_now_ms=lambda: 100_000)
    proof = nav.get_localization_proof()
    assert proof.observed_at_ms == 90_000
    assert nav.get_localization_proof() is None
    assert nav.get_localization_proof() is None
    assert nav.navigate_to_goal(2, 201) == (False, "") and not d.calls


def test_standard_client_cannot_plan_without_localization(monkeypatch):
    client = AimDKRpcClient()
    calls = []
    monkeypatch.setattr(client, "post_json", lambda *args: calls.append(args))
    nav = A3UNavAdapter(rpc_client=client)
    assert nav.navigate_to_goal(2, 201) == (False, "")
    assert nav.navigate_to_pose2d(2, 1, 2, 0) == (False, "")
    assert not calls and nav.get_pending_unknown_nav() is None


@pytest.mark.parametrize("state", FAILURES)
@pytest.mark.parametrize("task", [None, True, "bad", 2**64])
def test_malformed_auto_id_on_rejection_stays_unknown(state, task):
    d = Device()
    d.task, d.state = task, state
    nav = d.nav()
    assert nav.navigate_to_goal(2, 201) == (True, "")
    assert nav.get_pending_unknown_nav()["reason"] == "invalid_task_id"
    assert not nav.health_check() and len(d.calls) == 1


@pytest.mark.parametrize("state", FAILURES)
def test_auto_id_rejection_can_omit_task_id(state):
    client = AimDKRpcClient(transport=lambda *_: RpcResponse(True, 200, {"state": state}))
    nav = A3UNavAdapter(rpc_client=client)
    assert nav.navigate_to_goal(2, 201) == (False, "")
    assert nav.get_pending_unknown_nav() is None


def test_failed_refresh_does_not_reuse_cached_motion():
    d = Device()
    motion = d.motion()
    assert motion.health_check()
    d.now += 5
    d.action = None
    assert not motion.health_check()
    assert not motion.get_motion_control_action()
    assert not motion.health_check() and len(d.calls) == 2
