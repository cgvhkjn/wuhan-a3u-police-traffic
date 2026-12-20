"""插件式模块装配器与契约符合度校验工具（供全队集成联调使用）。"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import threading
import time
from typing import Any, Callable

from contracts.models import SelfCheckReport

from contracts.ports import (
    AuditLogPort,
    HallKnowledgePort,
    OfflineSpeechAssetPort,
    PerceptionPort,
    QueueCallPort,
    RobotAudioPort,
    RobotMotionPort,
    RobotNavPort,
    RobotSafetyPort,
    SignalSourcePort,
    TrafficTimingAdvisorPort,
)

from .config_loader import (
    load_approved_actions,
    load_offline_timing_plans,
    load_site_config,
)
from .state_machine import MissionOrchestrator

REQUIRED_PORTS: dict[str, tuple[type, str]] = {
    "motion_port": (RobotMotionPort, "吴鑫 (src/adapters/)"),
    "audio_port": (RobotAudioPort, "吴鑫 (src/adapters/)"),
    "nav_port": (RobotNavPort, "吴鑫 (src/adapters/)"),
    "safety_port": (RobotSafetyPort, "吴鑫 (src/adapters/)"),
    "signal_port": (SignalSourcePort, "吴鑫 (src/adapters/)"),
    "audit_port": (AuditLogPort, "汪佩琦 (src/dashboard/)"),
}

OPTIONAL_PORTS: dict[str, tuple[type, str]] = {
    "hall_kb_port": (HallKnowledgePort, "汪佩琦 (src/hall_service/)"),
    "queue_port": (QueueCallPort, "汪佩琦 (src/hall_service/)"),
    "perception_port": (PerceptionPort, "尹文卓 (src/perception/)"),
    "timing_advisor_port": (TrafficTimingAdvisorPort, "尹文卓 (src/perception/)"),
}

EXTENSION_PORTS: dict[str, tuple[type, str]] = {
    "offline_speech_port": (OfflineSpeechAssetPort, "吴鑫 (src/adapters/)"),
}


@dataclass(frozen=True)
class PortBindingStatus:
    name: str
    owner: str
    required: bool
    bound: bool
    compliant: bool


def verify_port_bindings(**ports: Any) -> list[PortBindingStatus]:
    """核对传入的各队员模块实现是否严格满足 src/contracts/ports.py 契约。"""
    results: list[PortBindingStatus] = []
    for name, (proto, owner) in REQUIRED_PORTS.items():
        obj = ports.get(name)
        results.append(
            PortBindingStatus(
                name=name,
                owner=owner,
                required=True,
                bound=obj is not None,
                compliant=(obj is not None and isinstance(obj, proto)),
            )
        )
    for name, (proto, owner) in OPTIONAL_PORTS.items():
        obj = ports.get(name)
        results.append(
            PortBindingStatus(
                name=name,
                owner=owner,
                required=False,
                bound=obj is not None,
                compliant=(True if obj is None else isinstance(obj, proto)),
            )
        )
    for name, (proto, owner) in EXTENSION_PORTS.items():
        if name not in ports:
            continue
        obj = ports.get(name)
        results.append(
            PortBindingStatus(
                name=name,
                owner=owner,
                required=False,
                bound=obj is not None,
                compliant=(True if obj is None else isinstance(obj, proto)),
            )
        )
    return results


def build_orchestrator_from_files(
    site_config_path: str | Path,
    approved_actions_path: str | Path,
    timing_plans_path: str | Path | None = None,
    **ports: Any,
) -> MissionOrchestrator:
    """从声明式配置文件与已校验的队员模块实现装配 MissionOrchestrator。"""
    statuses = verify_port_bindings(**ports)
    failures = [
        f"{s.name} [{s.owner}]: {'未注入' if not s.bound else '不满足 Protocol 契约'}"
        for s in statuses
        if (s.required and not s.compliant) or (s.bound and not s.compliant)
    ]
    if failures:
        raise TypeError("模块契约校验失败：\n - " + "\n - ".join(failures))

    for cb_name in ("recovery_authenticator", "clock_ms_fn", "monotonic_fn"):
        cb_val = ports.get(cb_name)
        if cb_val is not None and not callable(cb_val):
            raise TypeError(f"模块契约校验失败：{cb_name} 必须为可调用对象或 None")

    site_cfg = load_site_config(site_config_path)
    actions = load_approved_actions(approved_actions_path)
    plans = load_offline_timing_plans(timing_plans_path) if timing_plans_path else []

    extra_kwargs: dict[str, Any] = {}
    for opt_name in (
        "vision_action_map",
        "clock_ms_fn",
        "recovery_authenticator",
        "monotonic_fn",
        "max_vision_event_age_ms",
        "max_vision_event_future_skew_ms",
        "signal_recheck_threshold_ms",
    ):
        if opt_name in ports and ports[opt_name] is not None:
            extra_kwargs[opt_name] = ports[opt_name]

    return MissionOrchestrator(
        config=site_cfg,
        approved_actions=actions,
        motion_port=ports["motion_port"],
        audio_port=ports["audio_port"],
        nav_port=ports["nav_port"],
        safety_port=ports["safety_port"],
        signal_port=ports["signal_port"],
        audit_port=ports["audit_port"],
        hall_kb_port=ports.get("hall_kb_port"),
        queue_port=ports.get("queue_port"),
        perception_port=ports.get("perception_port"),
        timing_advisor_port=ports.get("timing_advisor_port"),
        offline_speech_port=ports.get("offline_speech_port"),
        offline_timing_plans=plans,
        **extra_kwargs,
    )


class OrchestratorSupervisor:
    """非演示运行态监控器：强制执行启动自检并按 AimDK ≤ 0.2 Hz 持续轮询安全监控通道。"""

    def __init__(
        self,
        orchestrator: MissionOrchestrator,
        operator_id: str = "system_supervisor",
        poll_interval_sec: float | None = None,
        now_ms_fn: Callable[[], int] | None = None,
    ) -> None:
        self._orch = orchestrator
        self._operator_id = operator_id
        min_interval = max(5.0, float(orchestrator.config.polling_guard.alert_poll_interval_sec))
        self._poll_interval_sec = (
            max(min_interval, float(poll_interval_sec)) if poll_interval_sec is not None else min_interval
        )
        self._now_ms = now_ms_fn or (lambda: int(time.time() * 1000))
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._last_self_check: SelfCheckReport | None = None
        self._poll_cycles: int = 0
        self._lock = threading.Lock()
        self._orch.attach_supervisor(self)

    @property
    def orchestrator(self) -> MissionOrchestrator:
        return self._orch

    @property
    def is_running(self) -> bool:
        with self._lock:
            return self._thread is not None and self._thread.is_alive()

    @property
    def last_self_check(self) -> SelfCheckReport | None:
        return self._last_self_check

    @property
    def poll_cycles(self) -> int:
        return self._poll_cycles

    def _ensure_monitor_thread_started(self) -> bool:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return True
            self._stop_event.clear()
            self._thread = threading.Thread(
                target=self._run_loop,
                name="a3u-safety-supervisor",
                daemon=True,
            )
            self._thread.start()
            return True

    def start_monitoring_only(self) -> bool:
        """P0-R10：仅启动后台安全监控线程，不解除任何业务锁、不进入自动营业，用于故障/ESTOP 后解除恢复互等。"""
        self._orch.attach_supervisor(self)
        return self._ensure_monitor_thread_started()

    def start(self) -> SelfCheckReport:
        """强制先执行启动自检；自检未通过则拒绝进入后台监控运行态（可改用 start_monitoring_only 仅启安全巡检）。"""
        self._orch.attach_supervisor(self)
        prestart_ctx = getattr(self._orch, "_supervisor_prestart_scope", None)
        if callable(prestart_ctx):
            with prestart_ctx(self):
                report = self._orch.run_self_check(
                    now_ms=self._now_ms(), operator_id=self._operator_id
                )
        else:
            report = self._orch.run_self_check(now_ms=self._now_ms(), operator_id=self._operator_id)
        self._last_self_check = report
        if not report.passed:
            return report

        self._ensure_monitor_thread_started()
        return report

    def poll_once(self, now_ms: int | None = None) -> bool:
        """P0-R03：统一走编排安全巡检与上升沿事件处置路径，禁止旁路 health_check 漏消费待处理事件。"""
        ts = now_ms if now_ms is not None else self._now_ms()
        self._poll_cycles += 1
        try:
            return self._orch.poll_safety_monitors(now_ms=ts, force_consume=True)
        except Exception as exc:
            sw_evt, hw_evt = self._orch._read_pending_safety_event_ids()
            self._orch._lock_on_safety_risk(
                risk_kind="safety_unavailable",
                reason=f"后台安全监控轮询异常（fail-closed）：{exc}",
                alert_signature=("safety_exception", type(exc).__name__),
                need_software_estop=True,
                now_ms=ts,
                operator_id=self._operator_id,
                sw_event_id=sw_evt,
                hw_event_id=hw_evt,
            )
            return True

    def _run_loop(self) -> None:
        while not self._stop_event.wait(timeout=self._poll_interval_sec):
            self.poll_once()

    def stop(self, timeout_sec: float = 2.0) -> None:
        self._stop_event.set()
        with self._lock:
            t = self._thread
        if t is not None and t.is_alive():
            t.join(timeout=timeout_sec)
        self._orch.detach_supervisor(self)
