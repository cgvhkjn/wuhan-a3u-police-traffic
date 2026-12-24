"""双站导航准入。hardware 仅选择适配器代码，所有设备与 HDU 请求均为内存回放。"""

from dataclasses import dataclass

import pytest
import yaml

from adapters import A3UNavAdapter, AimDKRpcClient, RpcResponse
from contracts.models import NavTaskState, SceneMode
from orchestrator import load_site_config
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL
from tests.scenarios.test_offline_admission import SiteRPC, _assemble, _hardware_supervisor

MOTION = "MotionControlAction_MOTION"
PASSIVE = "MotionControlAction_PASSIVE"
TASK = "9820900024371944166"
PNC = "http://10.42.10.11:53176/rpc/aimdk.protocol.PncService/"
MC = "http://10.42.10.12:56322/rpc/aimdk.protocol.MotionControlActionService/GetAction"


@dataclass(frozen=True)
class Route:
    site_id: str
    map_id: int
    targets: tuple[int, ...]


@pytest.fixture(params=[SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def station(request):
    path = request.param
    site = load_site_config(path)
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    patrol = raw["patrol"]
    route = Route(
        raw["site"]["site_id"],
        patrol["map_id"],
        tuple(row["target_id"] for row in patrol["waypoints"]),
    )
    assert site.site_id == route.site_id and site.mode == "simulation"
    expected = (2, (201, 202, 203, 204)) if path == SITE_1F_RAMP else (1, (101, 102, 103))
    assert (route.map_id, route.targets) == expected
    return site.model_copy(update={"mode": "hardware"}), route


class NavigationRPC(SiteRPC):
    """有正常探活与 PNC 回执，但没有任何重定位成功证明。绝不伪造定位接口。"""

    def __init__(self, site):
        super().__init__(site)
        self.mode = MOTION
        self.state = "PncServiceState_IDLE"
        self.events = []
        self.mode_reads = []
        self.state_reads = []

    def __call__(self, method, url, payload, timeout):
        action = url.rsplit("/", 1)[-1]
        self.events.append((action, dict(payload)))
        if action in {"GetAction", "ActionGetState", "PlanningNaviToGoal", "ActionCancel"}:
            expected = MC if action == "GetAction" else PNC + action
            if method != "POST" or url != expected:
                self.unexpected.append((method, url))
                return RpcResponse(False, 404)
        if action == "GetAction":
            self.mode_reads.append(self.mode)
            return RpcResponse(True, 200, {"info": {"current_action": self.mode}})
        if action == "ActionGetState":
            self.state_reads.append(self.state)
            # 探活不提供任务归属或定位证明。查询具体任务时再回显任务号。
            data = {"state": self.state}
            if payload.get("task_id") != 0:
                data["task_id"] = TASK
            return RpcResponse(True, 200, data)
        if action in {"PlanningNaviToGoal", "ActionCancel"}:
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": TASK})
        return super().__call__(method, url, payload, timeout)

    @property
    def submissions(self):
        return [
            data
            for name, data in self.events
            if "NaviTo" in name or name.startswith(("PlanningNavi", "SpinTurn"))
        ]


@pytest.fixture
def rig(station):
    site, route = station
    rpc = NavigationRPC(site)
    orch, audit, _ = _assemble(site, rpc)
    supervisor = _hardware_supervisor(orch)
    try:
        yield orch, supervisor, rpc, route, audit
    finally:
        supervisor.stop()
        assert not supervisor.is_running
        assert not rpc.replay_errors and not rpc.unexpected, (rpc.replay_errors, rpc.unexpected)


def _accepted_or_running(audit):
    return [
        (e.result, e.metadata.get("task_id"))
        for e in audit.order
        if e.category == "patrol_nav" and e.result in ("ACCEPTED", "RUNNING")
    ]


def test_passive_mc_blocks_hardware_startup(rig):
    orch, supervisor, rpc, route, audit = rig
    rpc.mode = PASSIVE
    report = supervisor.start()
    assert not report.passed and report.checks["motion"] is False, report.details
    assert any(name == "GetAction" for name, _ in rpc.events)
    assert not supervisor.is_running
    with pytest.raises(RuntimeError):
        orch.dispatch_patrol_waypoint(route.map_id, route.targets[0], "qa", 1000)
    assert not rpc.submissions
    assert not orch.active_nav_task_ids
    assert orch.scene != SceneMode.PATROL
    assert not _accepted_or_running(audit)


@pytest.mark.parametrize(
    "fault", ["no_localization", "foreign_map", "foreign_target", "mc_changed"]
)
def test_no_dispatch_without_verified_site_localization_and_motion(rig, fault):
    # §7.9.1 回读地图须与重定位一致。本站航点白名单属于项目验收要求。
    # 缺少定位来源时所有组合都应拦截，不能用探活或派发后撤销补证。
    orch, supervisor, rpc, route, audit = rig
    report = supervisor.start()
    assert not rpc.submissions, ("自检期间发生派发", rpc.submissions)
    assert not orch.active_nav_task_ids
    assert not rpc.unexpected and not rpc.replay_errors
    other = SITE_8F_HALL if route.map_id == 2 else SITE_1F_RAMP
    foreign = yaml.safe_load(other.read_text(encoding="utf-8"))["patrol"]
    foreign_target = foreign["waypoints"][0]["target_id"]
    assert foreign["map_id"] != route.map_id and foreign_target not in route.targets
    attempted_map = foreign["map_id"] if fault == "foreign_map" else route.map_id
    target = foreign_target if fault == "foreign_target" else route.targets[0]
    if not report.passed:
        failed = {k for k, v in report.checks.items() if v is False}
        assert failed and failed <= {"nav", "localization", "nav_readiness"}, report.details
        assert not supervisor.is_running
    else:
        assert supervisor.is_running and orch.scene == SceneMode.IDLE
        assert ("ActionGetState", {"task_id": 0}) in rpc.events
        assert ("GetAction", {}) in rpc.events
        assert rpc.mode_reads and rpc.mode_reads[-1] == MOTION
        assert rpc.state_reads and rpc.state_reads[-1] == NavTaskState.IDLE.value

    before = len(rpc.mode_reads)
    if fault == "mc_changed":
        rpc.mode = PASSIVE
    try:
        result = orch.dispatch_patrol_waypoint(attempted_map, target, "qa", 1000)
    except (RuntimeError, ValueError) as exc:
        result = str(exc)
        rejected = any(
            word in result.lower()
            for word in ("导航", "地图", "定位", "航点", "运控", "motion", "nav", "故障", "自检")
        )
    else:
        rejected = isinstance(result, tuple) and result == (False, "") and result[0] is False

    # 先收齐证据。返回拒绝、随后取消或退回 IDLE 均不能抵消已经发出的规划请求。
    accepted_or_running = _accepted_or_running(audit)
    checks = {
        "拒绝回执": rejected,
        "零派发": not rpc.submissions,
        "无在途任务": not orch.active_nav_task_ids,
        "未进入巡逻": orch.scene != SceneMode.PATROL,
        "无受理或运行审计": not accepted_or_running,
        "无异常请求": not rpc.unexpected and not rpc.replay_errors,
    }
    violations = [k for k, ok in checks.items() if not ok]
    assert not violations, (
        f"{route.site_id}/{fault} 未满足={violations} 自检通过={report.passed} "
        f"请求地图和航点={(attempted_map, target)} 运控输入={rpc.mode} 派发阶段读回={rpc.mode_reads[before:]} "
        f"回执={result} RPC={rpc.submissions} 场景={orch.scene.value} "
        f"在途={orch.active_nav_task_ids} 受理或运行审计={accepted_or_running}"
    )


@pytest.mark.parametrize("state", ["PncServiceState_UNDEFINED", "PncServiceState_INVALID"])
def test_unknown_pnc_state_not_usable_as_health(station, state):
    site, route = station
    rpc = NavigationRPC(site)
    clock = [0.0]
    nav = A3UNavAdapter(
        endpoints=site.aimdk,
        polling_guard=site.polling_guard,
        rpc_client=AimDKRpcClient(transport=rpc),
        monotonic_fn=lambda: clock[0],
    )
    interval = site.polling_guard.nav_poll_interval_sec
    rpc.state = state
    cold = nav.health_check()
    assert rpc.events == [("ActionGetState", {"task_id": 0})]
    rpc.state = NavTaskState.IDLE.value
    clock[0] = interval - 0.001
    cached = nav.health_check()
    assert rpc.state_reads == [state]
    clock[0] = interval
    restored = nav.health_check()
    rpc.state = state
    clock[0] = interval * 2
    invalid_again = nav.health_check()
    assert rpc.state_reads == [state, NavTaskState.IDLE.value, state]
    assert rpc.events == [("ActionGetState", {"task_id": 0})] * 3 and not rpc.unexpected
    assert cold is False and cached is False and restored is True and invalid_again is False, (
        f"{route.site_id}/{state} 冷启动={cold} 限频窗口={cached} 新鲜 IDLE={restored} 再次未知={invalid_again}"
    )


@pytest.mark.parametrize("state", [None, "", False, 1, "invalid"])
def test_malformed_health_reply_is_not_positive(station, state):
    site, _ = station
    rpc = NavigationRPC(site)
    rpc.state = state
    nav = A3UNavAdapter(
        endpoints=site.aimdk,
        polling_guard=site.polling_guard,
        rpc_client=AimDKRpcClient(transport=rpc),
    )
    assert nav.health_check() is False
    assert not rpc.unexpected and rpc.events == [("ActionGetState", {"task_id": 0})]


def test_task_poll_cannot_turn_invalid_state_into_cached_health(station):
    site, route = station
    rpc = NavigationRPC(site)
    rpc.state = "PncServiceState_INVALID"
    nav = A3UNavAdapter(
        endpoints=site.aimdk,
        polling_guard=site.polling_guard,
        rpc_client=AimDKRpcClient(transport=rpc),
        monotonic_fn=lambda: 0.0,
    )
    # 先获得真实适配器受理号，排除查询未登记任务导致的本地拒绝。
    assert nav.navigate_to_goal(route.map_id, route.targets[0]) == (True, TASK)
    assert nav.get_task_state(TASK) is NavTaskState.UNDEFINED
    healthy = nav.health_check()
    assert nav.last_task_id == TASK
    assert not rpc.unexpected and len(rpc.submissions) == 1
    assert rpc.events == [
        ("PlanningNaviToGoal", rpc.submissions[0]),
        ("ActionGetState", {"task_id": int(TASK)}),
    ]
    assert healthy is False, "同一限频窗口内，未知任务状态被复用为健康回执"


@pytest.mark.parametrize("state", list(NavTaskState))
def test_real_adapter_preserves_state_without_inventing_arrival(station, state):
    # 独立检查协议解码，不表示已通过现场准入或实物抵达。
    site, route = station
    rpc = NavigationRPC(site)
    rpc.state = state.value
    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=rpc))
    assert nav.navigate_to_goal(route.map_id, route.targets[0]) == (True, TASK)
    assert len(rpc.submissions) == 1
    assert nav.get_task_state(TASK) is state
    assert rpc.events[-1] == ("ActionGetState", {"task_id": int(TASK)})


@pytest.mark.parametrize("other", [None, "0", "42"])
def test_wrong_task_cannot_confirm_success_or_cancellation(other):
    sent = []

    def transport(method, url, payload, timeout):
        action = url.rsplit("/", 1)[-1]
        sent.append(action)
        if action == "PlanningNaviToGoal":
            return RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": TASK})
        state = "PncServiceState_SUCCESS" if action == "ActionGetState" else "CommonState_SUCCESS"
        return RpcResponse(True, 200, {"state": state, "task_id": other})

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=transport))
    assert nav.navigate_to_goal(2, 201) == (True, TASK)
    assert nav.get_task_state(TASK) is NavTaskState.UNDEFINED
    assert nav.cancel_task(TASK) is False
    assert nav.last_task_id == TASK
    assert sent == ["PlanningNaviToGoal", "ActionGetState", "ActionCancel"]


@pytest.mark.parametrize(
    "first",
    [
        RpcResponse(False, 504),
        RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": ""}),
    ],
    ids=["timeout", "no_id"],
)
def test_unknown_submission_is_not_cleared_by_probe_or_another_request(station, first):
    _, route = station
    sent = []

    def transport(method, url, payload, timeout):
        sent.append((url.rsplit("/", 1)[-1], payload.copy()))
        return (
            first
            if len(sent) == 1
            else RpcResponse(True, 200, {"state": "CommonState_SUCCESS", "task_id": TASK})
        )

    nav = A3UNavAdapter(rpc_client=AimDKRpcClient(transport=transport))
    first_result = nav.navigate_to_goal(route.map_id, route.targets[0])
    healthy = nav.health_check()
    second_result = nav.navigate_to_goal(route.map_id, route.targets[1])
    goals = [p["target_id"] for name, p in sent if name == "PlanningNaviToGoal"]
    assert goals == [route.targets[0]], (first_result, healthy, second_result, goals)
    assert first_result == (True, "") and healthy is False
    assert not second_result[1] and not nav.last_task_id
