"""远征 A3 Ultra 规划导航与任务控制适配器（实现 RobotNavPort）。

严格对齐 AimDK V3.3 官方开发指导手册 7.9 节（ADU:53176 PncService）：
- 支持到目标点导航（PlanningNaviToGoal）与到 2D 位姿导航（PlanningNaviToPose2D）；
- 响应返回 64 位整数字符串形式的 task_id，后续状态查询与暂停/恢复/取消接口将 ASCII 纯数字 task_id 转为整数发送；
- ActionGetState 与 health_check 均内置 < 1 Hz 频控门控（默认 >= 1.25 s），且缓存带容量上限防止长跑内存增长。
"""

from __future__ import annotations

import logging
import re
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import asdict, dataclass
from typing import Any, Callable

from contracts.models import AimDKEndpointsConfig, NavTaskState, PollingGuardConfig
from .rpc_client import AimDKRpcClient, MinIntervalGate, RpcHandoff

try:
    from contracts.models import NavLocalizationProof
except ImportError:
    # 独立 #44 还没有 #43 的可选准入契约。合并后直接使用公共模型。
    @dataclass(frozen=True, slots=True)
    class NavLocalizationProof:
        localized: bool
        map_id: int
        site_id: str
        observed_at_ms: int
        source: str
        max_age_ms: int = 10_000


LocalizationProvider = Callable[[], NavLocalizationProof | None]
logger = logging.getLogger(__name__)

COMMON_STATE_SUCCESS = "CommonState_SUCCESS"
COMMON_STATE_FAILURES = ("CommonState_FAILURE", "CommonState_FAILED")
DEFAULT_MAX_CACHED_TASKS = 256

# 与编排层的保留身份一致。具名身份的真实性、授权和设备证据仍须由编排层核查。
_RESERVED_OPERATORS = frozenset({
    "default", "operator", "anonymous", "guest", "unknown", "unknown_operator",
    "dashboard", "dashboard_operator", "web", "auto", "system", "admin",
})

# 旧端口只有文字依据。只接受完整的肯定结论，不能从备注、问句或否定句提取关键词。
_CLEARANCE_STATEMENT = re.compile(
    r"(?P<source>现场|人工|模拟)?(?P<verified>已)?(?:核实|确认)"
    r"(?:设备|机器人|导航|导航任务|缺号任务|未知导航任务|旧导航|(?:目标)?(?P<target>[0-9]+))"
    r"(?P<outcome>已停止|已停稳|未受理|停止)。?"
)


def _as_clean_str(value: Any) -> str:
    if value is None:
        return ""
    return str(value).strip()


@dataclass(frozen=True, slots=True)
class _UnknownNavigation:
    """未获可信回执的原始请求。仅供本机排查，事件号不是设备任务号或核销凭据。"""

    event_id: str
    submitted_at: float
    map_id: int
    requested_task_id: int
    target_id: int | None
    pose: tuple[float, float, float] | None
    reason: str


@dataclass(slots=True)
class _ResumeRequest:
    task_id: str
    handoff: RpcHandoff
    committed: bool = False
    paused: bool = False


class A3UNavAdapter:
    """AimDK V3.3 规划导航真机适配器（对应 RobotNavPort）。"""

    def __init__(
        self,
        endpoints: AimDKEndpointsConfig | None = None,
        polling_guard: PollingGuardConfig | None = None,
        rpc_client: AimDKRpcClient | None = None,
        monotonic_fn: Callable[[], float] | None = None,
        max_cached_tasks: int = DEFAULT_MAX_CACHED_TASKS,
        *,
        site_id: str | None = None,
        expected_map_id: int | None = None,
        localization_provider: LocalizationProvider | None = None,
        localization_now_ms: Callable[[], int] | None = None,
    ) -> None:
        if max_cached_tasks <= 0:
            raise ValueError("max_cached_tasks 必须大于 0")
        self._endpoints = endpoints or AimDKEndpointsConfig()
        self._guard = polling_guard or PollingGuardConfig()
        self._client = rpc_client or AimDKRpcClient(timeout_sec=2.0)
        self._max_cached_tasks = int(max_cached_tasks)
        self._site_id = site_id
        self._expected_map_id = expected_map_id
        self._localization_provider = localization_provider
        self._now_ms = localization_now_ms or (lambda: time.time_ns() // 1_000_000)
        # 站点装配和真实传输均需证明。独立内存协议测试可不绑定站点。
        self._require_localization = (
            site_id is not None or localization_provider is not None
            or not self._client.uses_custom_transport
        )

        pnc_base = (
            f"http://{self._endpoints.adu_ip}:{self._endpoints.pnc_rpc_port}"
            "/rpc/aimdk.protocol.PncService"
        )
        self._navi_goal_url = f"{pnc_base}/PlanningNaviToGoal"
        self._navi_pose2d_url = f"{pnc_base}/PlanningNaviToPose2D"
        self._get_state_url = f"{pnc_base}/ActionGetState"
        self._pause_url = f"{pnc_base}/ActionPause"
        self._resume_url = f"{pnc_base}/ActionResume"
        self._cancel_url = f"{pnc_base}/ActionCancel"

        self._monotonic = monotonic_fn or time.monotonic
        self._state_gate = MinIntervalGate(
            self._guard.nav_poll_interval_sec,
            monotonic_fn=self._monotonic,
        )
        self._state_gate.bind(self._client, self._get_state_url, 1.000001)
        self._lock = threading.Lock()
        self._last_task_id: str = ""
        # 规划和已进入传输交接的恢复共用一个派发位置，网络等待不持锁。
        self._submitting = False
        self._resume: _ResumeRequest | None = None
        self._pending_nav: _UnknownNavigation | None = None
        self._last_cleared_nav: _UnknownNavigation | None = None
        self._pending_cancels: set[str] = set()
        self._cached_states: OrderedDict[str, NavTaskState] = OrderedDict()
        self._pending_polls: dict[str, object] = {}
        self._latest_probe: object | None = None
        self._last_health_ok: bool | None = None

    def get_localization_proof(self) -> NavLocalizationProof | None:
        """读取可信定位桥的最新快照。观测与编排均使用 Unix 毫秒，不以读取时间刷新证明。"""
        if self._localization_provider is None or not self._site_id:
            return None
        try:
            sample = self._localization_provider()
            if not isinstance(sample, NavLocalizationProof):
                return None
            # 公共模型可变。先复制标量，校验与返回使用同一次观测。
            localized, map_id, site = sample.localized, sample.map_id, sample.site_id
            observed, source, ttl = sample.observed_at_ms, sample.source, sample.max_age_ms
            now = self._now_ms()
            if (
                localized is not True or type(map_id) is not int or map_id <= 0
                or (self._expected_map_id is not None and map_id != self._expected_map_id)
                or not isinstance(site, str) or not site.strip() or site != self._site_id
                or not isinstance(source, str) or not source.strip()
                or type(observed) is not int or observed <= 0 or type(now) is not int
                or type(ttl) is not int or not 0 < ttl <= 10_000
                or not -1_000 <= now - observed <= ttl
            ):
                return None
            return NavLocalizationProof(
                localized=localized, map_id=map_id, site_id=site, source=source,
                observed_at_ms=observed, max_age_ms=ttl,
            )
        except Exception as exc:
            logger.warning("定位证明不可用 (%s)", type(exc).__name__)
            return None

    @property
    def _unknown_submission(self) -> bool:
        # 锁定状态只取决于未核清记录，避免布尔标记与记录各自更新。
        return self._pending_nav is not None

    def get_pending_unknown_nav(self) -> dict[str, Any] | None:
        """返回独立快照。调用者改写字典不能改动锁内记录，位姿始终为元组。"""
        with self._lock:
            pending = self._pending_nav
        return asdict(pending) if pending is not None else None

    def acknowledge_unknown_submission_cleared(
        self, *, event_id: str, operator_id: str, evidence: str, now_ms: int,
    ) -> bool:
        """编排负责鉴权、核实证据和审计。这里仅核销同一笔无号提交。"""
        if not all(type(value) is str and value.strip() for value in (
            event_id, operator_id, evidence,
        )):
            return False
        if type(now_ms) is not int or now_ms < 0:
            return False
        if not operator_id.isprintable() or operator_id.strip().casefold() in _RESERVED_OPERATORS:
            return False
        if not evidence.isprintable():
            return False
        statement = _CLEARANCE_STATEMENT.fullmatch(evidence.strip())
        if statement is None:
            return False
        # “确认设备停止”也可能是要求执行确认，只有完成式“已核实设备停止”可用。
        if statement["outcome"] == "停止" and not statement["verified"]:
            return False
        if statement["source"] == "模拟":
            if getattr(self._client, "uses_custom_transport", False) is not True:
                return False
        with self._lock:
            pending = self._pending_nav
            # 每笔本地记录都有唯一事件号，不能用空号代指当前记录。
            if pending is None or pending.event_id != event_id or self._submitting:
                return False
            if self._pending_cancels or self._resume is not None:
                return False
            target = statement["target"]
            if target is not None and target != str(pending.target_id):
                return False
            self._last_cleared_nav = pending
            self._pending_nav = None
            # 不沿用核销前的探活结果或迟到回执，下一次探测仍受原频控约束。
            self._latest_probe = None
            self._last_health_ok = None
            return True

    def rollback_unknown_submission_clearance(
        self, *, event_id: str, reason: str = "",
    ) -> bool:
        """核销期间停机或审计失败时，仅恢复刚核销的原始记录。原因由编排层审计。"""
        if type(event_id) is not str or not event_id:
            return False
        with self._lock:
            cleared = self._last_cleared_nav
            if self._submitting or self._pending_nav is not None:
                return False
            if cleared is None or cleared.event_id != event_id:
                return False
            self._pending_nav = cleared
            self._last_cleared_nav = None
            self._latest_probe = None
            self._last_health_ok = None
            return True

    @property
    def last_task_id(self) -> str:
        with self._lock:
            return self._last_task_id

    def navigate_to_goal(
        self,
        map_id: int,
        target_id: int,
        task_id: int = 0,
    ) -> tuple[bool, str]:
        """下发到点导航任务（task_id=0 由 PNC 自动分配），返回受理标记与任务号，真值配空号表示结果未知、须人工核对。"""
        payload: dict[str, Any] = {
            "task_id": int(task_id),
            "map_id": int(map_id),
            "target_id": int(target_id),
            "guide_line_id": 0,
            "ackerman_mode": False,
        }
        return self._submit_navigation(self._navi_goal_url, payload)

    def navigate_to_pose2d(
        self,
        map_id: int,
        x: float,
        y: float,
        angle: float,
        task_id: int = 0,
    ) -> tuple[bool, str]:
        """下发 2D 位姿导航任务（长度单位 m，角度单位 rad），返回受理标记与任务号，真值配空号表示结果未知、须人工核对。"""
        payload: dict[str, Any] = {
            "task_id": int(task_id),
            "map_id": int(map_id),
            "pose": {
                "position": {"x": float(x), "y": float(y)},
                "angle": float(angle),
            },
            "ackerman_mode": False,
        }
        return self._submit_navigation(self._navi_pose2d_url, payload)

    def get_task_state(self, task_id: str) -> NavTaskState:
        """查询导航任务状态（内置 < 1 Hz 限流，未到间隔返回缓存值）。"""
        return self._query_task_state(task_id, fresh=False)

    def get_fresh_task_state(self, task_id: str) -> NavTaskState:
        """仅返回本次同号实查结果。限频或回执作废时不能用缓存确认运行。"""
        return self._query_task_state(task_id, fresh=True)

    def _query_task_state(self, task_id: str, *, fresh: bool) -> NavTaskState:
        key = self._parse_task_id(task_id)
        if not key:
            return NavTaskState.UNDEFINED
        with self._lock:
            if not self._state_gate.try_acquire():
                if fresh:
                    return NavTaskState.UNDEFINED
                return self._cached_states.get(key, NavTaskState.UNDEFINED)
            # 同一任务只接受最新查询，暂停、恢复、取消等成功回执会作废旧查询。
            token = object()
            self._pending_polls[key] = self._latest_probe = token
            # 任务查询与探活共用频控。新查询在途时不能沿用上个窗口的健康结论。
            self._last_health_ok = None

        encoded = self._encode_task_id(key)
        resp = self._client.post_json(self._get_state_url, {"task_id": encoded})
        mismatched = resp.ok and self._parse_task_id(resp.data.get("task_id")) != key
        raw_state = _as_clean_str(resp.data.get("state")) if resp.ok else ""
        state = self._parse_nav_state(raw_state)
        with self._lock:
            if self._pending_polls.get(key) is not token:
                if fresh:
                    return NavTaskState.UNDEFINED
                return self._cached_states.get(key, NavTaskState.UNDEFINED)
            # 本实例或其他实例已发起新一轮探测时，迟到回执也不能充当实时证据。
            if fresh and (self._latest_probe is not token or not self._state_gate.owns_latest()):
                self._pending_polls.pop(key)
                return NavTaskState.UNDEFINED
            if self._latest_probe is token:
                self._last_health_ok = not mismatched and state is not NavTaskState.UNDEFINED
            if mismatched:
                # 本次查询无法确认，保留此前同号回执的缓存，不能冒用其他任务的状态。
                self._pending_polls.pop(key)
                logger.warning("导航状态回执缺号或串号，忽略任务 %s 的查询结果", key)
                return NavTaskState.UNDEFINED
            self._remember_task_state_locked(key, state)
            return state

    def pause_task(self, task_id: str) -> bool:
        """暂停指定导航任务。"""
        return self._control_task(self._pause_url, task_id, NavTaskState.PAUSED)

    def resume_task(self, task_id: str) -> bool:
        """交付前可撤销，交付后与新规划互斥，迟到回执不得覆盖暂停或取消。"""
        key = self._parse_task_id(task_id)
        if not key:
            return False

        def commit() -> bool:
            with self._lock:
                if self._resume is not request or self._has_unsettled_navigation_locked():
                    return False
                self._submitting = request.committed = True
                return True

        request = _ResumeRequest(key, RpcHandoff(commit))
        with self._lock:
            if self._resume is not None or self._has_unsettled_navigation_locked():
                return False
            self._resume = request
        settled = False
        try:
            resp = self._client.post_guarded(
                self._resume_url, {"task_id": int(key)}, request.handoff,
            )
            with self._lock:
                if self._resume is not request or resp is None or not resp.ok:
                    return False
                if self._parse_task_id(resp.data.get("task_id")) != key:
                    return False
                state = resp.data.get("state")
                settled = state == COMMON_STATE_SUCCESS or state in COMMON_STATE_FAILURES
                if request.paused or state != COMMON_STATE_SUCCESS:
                    return False
                # 恢复受理只作废旧状态，须等待新的同号 ActionGetState。
                self._remember_task_state_locked(key, NavTaskState.UNDEFINED)
                return True
        finally:
            with self._lock:
                if self._resume is request:
                    # 已交付但结果未知，必须收到同号取消确认，不能依赖旧的健康缓存。
                    if request.handoff.submitted_ns is not None and not settled:
                        self._pending_cancels.add(key)
                    self._resume = None
                if request.committed:
                    self._submitting = False

    def _revoke_resume_locked(self, *, pause: bool = False) -> None:
        if self._resume is None:
            return
        handoff = self._resume.handoff
        handoff.revoke()
        # 暂停阻止旧回执覆盖状态，但不能代替取消核清已交付的恢复。
        if not pause or handoff.submitted_ns is None:
            self._resume = None

    def cancel_task(self, task_id: str) -> bool:
        """取消指定导航任务（急停或任务中止时优先调用）。"""
        return self._control_task(self._cancel_url, task_id, NavTaskState.IDLE)

    def _has_unsettled_navigation_locked(self) -> bool:
        """持锁检查。提交未返回、提交未知或取消未确认时，探活和恢复均不能放行。"""
        return self._submitting or self._unknown_submission or bool(self._pending_cancels)

    def health_check(self) -> bool:
        """通过 ActionGetState(task_id=0) 探测 ADU PNC 服务在线状态（遵守 < 1 Hz 门控）。"""
        with self._lock:
            # 编排人工核销不能替代本端核清。#43 恢复前会复检全部端口。
            if self._has_unsettled_navigation_locked():
                return False
            if not self._state_gate.try_acquire():
                return self._state_gate.owns_latest() and self._last_health_ok is True
            token = self._latest_probe = object()
            self._last_health_ok = None

        resp = self._client.post_json(self._get_state_url, {"task_id": 0})
        raw_state = _as_clean_str(resp.data.get("state")) if resp.ok else ""
        state = self._parse_nav_state(raw_state)
        with self._lock:
            if self._latest_probe is token:
                self._last_health_ok = state is not NavTaskState.UNDEFINED
            return (
                not self._has_unsettled_navigation_locked()
                and self._state_gate.owns_latest() and self._last_health_ok is True
            )

    def _submit_navigation(
        self,
        url: str,
        payload: dict[str, Any],
    ) -> tuple[bool, str]:
        """沿用编排层三态编码。True 配空号只表示可能受理，禁止重派。"""
        with self._lock:
            if self._unknown_submission:
                return True, ""
            if self._submitting or self._pending_cancels:
                return False, ""  # 本次明确未发送
            self._revoke_resume_locked()
            # 新规划占用派发位置后，旧核销的补偿窗口已关闭。
            self._last_cleared_nav = None
            self._submitting = True
        try:
            if self._require_localization:
                proof = self.get_localization_proof()
                if proof is None or proof.map_id != payload["map_id"]:
                    return False, ""
            # 在交给传输层之前复制标量，避免错误回执或原地修改污染目标和时间。
            event_id = uuid.uuid4().hex
            submitted_at = self._monotonic()
            map_id, requested_id = payload["map_id"], payload["task_id"]
            target_id = payload.get("target_id")
            pose = None
            if target_id is None:
                position = payload["pose"]["position"]
                pose = (position["x"], position["y"], payload["pose"]["angle"])

            try:
                resp = self._client.post_json(url, payload)
                state = resp.data.get("state") if resp.ok is True else None
                returned_id = self._parse_task_id(resp.data.get("task_id")) if resp.ok else ""
            except Exception:
                reason = "rpc_exception"
            else:
                if resp.ok is not True:
                    reason = "rpc_failed"
                elif state != COMMON_STATE_SUCCESS and state not in COMMON_STATE_FAILURES:
                    reason = "invalid_state"
                elif not returned_id and (
                    requested_id or state == COMMON_STATE_SUCCESS or "task_id" in resp.data
                ):
                    # 仅自动编号的明确拒绝允许省略任务号。
                    reason = "invalid_task_id"
                elif requested_id and returned_id != str(requested_id):
                    reason = "mismatched_task_id"
                elif state in COMMON_STATE_FAILURES:
                    return False, ""
                else:
                    with self._lock:
                        self._last_task_id = returned_id
                        self._remember_task_state_locked(returned_id, NavTaskState.UNDEFINED)
                    return True, returned_id

            # 请求可能已经送达。只允许按本次事件核销，急停、探活和其他任务回执均不能解锁。
            with self._lock:
                self._pending_nav = _UnknownNavigation(
                    event_id, submitted_at, map_id, requested_id, target_id, pose, reason,
                )
            logger.error("导航提交未确认，禁止重派，事件=%s 原因=%s", event_id, reason)
            return True, ""
        finally:
            with self._lock:
                self._submitting = False

    @staticmethod
    def _parse_task_id(value: Any) -> str:
        """校验服务端分配的正 uint64 任务号，0 仅用作请求占位值。"""
        if isinstance(value, str):
            value = value.strip()
            if not (1 <= len(value) <= 20 and value.isascii() and value.isdigit()):
                return ""
            value = int(value)
        if type(value) is not int or not 0 < value < 2**64:
            return ""
        return str(value)

    def _control_task(self, url: str, task_id: str, state: NavTaskState) -> bool:
        """只在控制成功后更新对应任务，失败时保留原任务供后续跟踪。"""
        key = self._parse_task_id(task_id)
        if not key:
            return False
        with self._lock:
            request = self._resume
            if request and (not request.committed or request.task_id == key):
                self._revoke_resume_locked(pause=state == NavTaskState.PAUSED)
            if state == NavTaskState.IDLE:
                self._pending_cancels.add(key)
        resp = self._client.post_json(url, {"task_id": int(key)})
        if not resp.ok or resp.data.get("state") != COMMON_STATE_SUCCESS:
            return False
        # 暂停、恢复和取消均须确认同一任务，错号或缺号不能改写原任务状态。
        if self._parse_task_id(resp.data.get("task_id")) != key:
            logger.error("导航控制回执缺号或串号，任务 %s 未确认，保留跟踪", key)
            return False
        with self._lock:
            if request and self._resume is request and request.task_id == key:
                request.paused = True
            self._remember_task_state_locked(key, state)
            if state == NavTaskState.IDLE:
                self._pending_cancels.discard(key)
                if self._last_task_id == key:
                    self._last_task_id = ""
        return True

    def _remember_task_state_locked(self, key: str, state: NavTaskState) -> None:
        """同步作废旧查询。即使新旧状态相同，也不能接受更早发出的回执。"""
        self._pending_polls.pop(key, None)
        self._cached_states[key] = state
        self._cached_states.move_to_end(key)
        while len(self._cached_states) > self._max_cached_tasks:
            self._cached_states.popitem(last=False)

    @staticmethod
    def _encode_task_id(task_id: str) -> int | str:
        """将 ASCII 纯数字字符串 task_id 转为整数以对齐 AimDK 官方入参示例。"""
        cleaned = _as_clean_str(task_id)
        if not cleaned:
            return 0
        # uint64 十进制最长 20 位，避免对超长输入执行大整数转换。
        if len(cleaned) <= 20 and cleaned.isascii() and cleaned.isdigit():
            return int(cleaned)
        return cleaned

    @staticmethod
    def _parse_nav_state(raw: str) -> NavTaskState:
        for member in NavTaskState:
            if member.value == raw:
                return member
        return NavTaskState.UNDEFINED
