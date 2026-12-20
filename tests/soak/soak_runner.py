"""8 小时内部连续运行压测脚本（Issue #2｜tests/soak/）。

设计特点：
1. 直接对接 `MissionOrchestrator.get_runtime_snapshot()`，持续统计有效作业时长（worken）、
   动作-语音同步起始差 P95、执行成功率（execution_success_rate）、真实系统可用率
   （availability_ratio，扣除故障/急停/接管/非预期失败不可用周期）、故障与人工介入次数；
2. 双模式运行：
   - 虚拟时钟步进模式（默认，供 CI / `python -m pytest -v` 秒级跑完 8h 逻辑周期）；
   - 真实挂机模式（`--realtime`，以启动墙钟为锚点，基于 `time.monotonic()`
     推进业务时戳及补偿漂移，墙钟回拨或丢失整周期时拒验并走统一停机）；
3. 支持通过 `ports` 注入外部真实/仿真适配层，显式记录受测端口类型、按站点配置驱动巡逻、
   监测大厅/叫号业务播报失败与审计清账状态、支持 SQLite 多批循环补传与 `tracemalloc` 观测。

启动前提（需将 `src` 加入 `PYTHONPATH`）：
    # Linux / macOS
    PYTHONPATH=src python -m tests.soak.soak_runner --hours 8 --output runtime/soak_8h.json
    # Windows PowerShell
    $env:PYTHONPATH="src"; python -m tests.soak.soak_runner --hours 8 --realtime `
      --output runtime/soak_8h_realtime.json
"""

from __future__ import annotations

import argparse
import inspect
import json
import math
import os
import sys
import threading
import time
import tracemalloc
import uuid
from collections.abc import Callable, Iterator, Sequence
from concurrent.futures import Future, wait
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch

import yaml

from contracts import (
    ApprovedActionUnit,
    AuditLogEntry,
    AuthorizedCommand,
    ControlOwner,
    EmergencyState,
    EventType,
    HallQueryRequest,
    LampPhase,
    NavTaskState,
    QueueCallRecord,
    QueueSource,
    SceneMode,
    SignalLampState,
    VisionEvent,
    models,
)
from orchestrator import MissionOrchestrator, load_approved_actions
from orchestrator.sync_executor import SyncActionAudioExecutor, SyncExecutionReceipt
from tests.fakes.in_memory_ports import FakeQueueCallPort
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    ReplayClock,
    build_scenario_orchestrator,
)

MAX_FAILURE_NOTES = 50
MAX_AUDIT_SYNC_BATCHES = 500
MAX_AUDIT_SYNC_WALL_SEC = 5.0
RunStatus = Literal["running", "completed", "interrupted", "aborted"]
AuditDrainStatus = Literal["drained", "pending_offline", "pending_backlog", "unknown"]
OwnedLockKind = Literal["planned_fault", "planned_takeover", "planned_estop"]


@dataclass(frozen=True)
class SitePatrolSpec:
    """从声明式站点 YAML 加载的巡逻地图与航点列表。"""

    map_id: int
    waypoints: tuple[int, ...]


@dataclass
class ShutdownReceipt:
    """逐通道停机真实回执（绝不凭假设覆盖底层失败状态）。"""

    attempted: bool = False
    all_stopped: bool = True
    channels: dict[str, str] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)
    pending_nav_task_ids: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return {
            "attempted": self.attempted,
            "all_stopped": self.all_stopped,
            "channels": dict(self.channels),
            "errors": list(self.errors),
            "pending_nav_task_ids": list(self.pending_nav_task_ids),
        }


class _PlannedStopFailure(RuntimeError):
    """演练未取得完整停止回执，禁止自动复位与恢复。"""


@dataclass
class _StrictStopPort:
    """只为压测代理端口。先校验原始停机回执，避免执行器将非空字符串等转成 True。"""

    port: Any

    def __getattr__(self, name: str) -> Any:
        method = getattr(self.port, name)
        if name not in ("reset_motion", "stop_tts", "stop_hal_audio"):
            return method

        def confirmed(*args: Any, **kwargs: Any) -> bool:
            return method(*args, **kwargs) is True

        return confirmed


class _TrackingSyncExecutor(SyncActionAudioExecutor):
    """在不改动 src/ 的前提下被动观测纯语音播报与停机回执的轻量子类。"""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.stop_calls = 0
        self.speak_calls: int = 0
        self.last_speak_result: tuple[bool, str, str] | None = None
        self.last_stop_info: dict[str, bool] | None = None
        self.last_stop_error: str | None = None

    def speak_only(
        self,
        text: str,
        offline_file: str = "",
        network_online: bool = False,
        trace_prefix: str = "speech",
    ) -> tuple[bool, str, str]:
        result = super().speak_only(
            text=text,
            offline_file=offline_file,
            network_online=network_online,
            trace_prefix=trace_prefix,
        )
        self.speak_calls += 1
        self.last_speak_result = result
        return result

    def stop_immediately(self) -> dict[str, bool]:
        self.stop_calls += 1
        self.last_stop_info = None
        self.last_stop_error = None
        try:
            info = super().stop_immediately()
        except Exception as exc:
            self.last_stop_error = f"{type(exc).__name__}: {exc}"
            raise
        self.last_stop_info = dict(info)
        return info


@dataclass(frozen=True)
class SoakConfig:
    site_config_path: Path = SITE_1F_RAMP
    duration_sec: int = 8 * 3600  # 28,800s = 8 小时
    step_interval_sec: float = 10.0  # 每 10s 一个周期（严守 <= 0.2Hz 安全轮询红线）
    snapshot_interval_sec: int = 1800  # 每 30 分钟采集一次 get_runtime_snapshot()
    realtime: bool = False
    inject_planned_faults: bool = True
    inject_manual_interventions: bool = True
    checkpoint_path: Path | None = None
    track_memory: bool = True
    max_consecutive_failures: int = 20
    require_audit_drain: bool = True
    audit_sync_timeout_sec: float = MAX_AUDIT_SYNC_WALL_SEC


@dataclass
class SoakSummary:
    site_id: str
    run_status: RunStatus
    abort_reason: str
    planned_duration_sec: int
    simulated_elapsed_sec: int
    actual_monotonic_elapsed_sec: float
    total_cycles: int
    completed_cycles: int
    in_progress_cycle: int | None
    interrupted: bool
    overrun_cycles: int
    skipped_catchup_cycles: int
    unsupported_fault_injections: int
    snapshots_collected: int
    total_executions: int
    successful_executions: int
    execution_success_rate: float
    unavailable_cycles: int
    availability_ratio: float
    unexpected_failures: int
    worken_active_ms: int
    worken_active_hours: float
    sync_skew_samples: int
    sync_skew_p95_ms: float
    fault_count: int
    estop_count: int
    manual_takeover_count: int
    human_review_pending_count: int
    pending_audit_logs_end: int | None
    offline_sync_recovered_total: int
    safety_polls_executed: int
    memory_start_kib: float
    memory_end_kib: float
    memory_peak_kib: float
    memory_growth_kib: float
    require_audit_drain: bool = True
    audit_drain_status: AuditDrainStatus = "drained"
    final_scene: str = ""
    final_control_owner: str = ""
    hall_audio_failures: int = 0
    queue_audio_failures: int = 0
    nav_cleanup_failures: int = 0
    shutdown_status: dict[str, object] = field(default_factory=dict)
    bound_port_types: dict[str, str] = field(default_factory=dict)
    failure_notes: list[str] = field(default_factory=list)
    periodic_snapshots: list[dict[str, object]] = field(default_factory=list)

    audit_write_rejections: int = 0
    audit_unique_writes: int = 0
    missing_queue_calls: int = 0
    expected_queue_calls: int = 0
    unknown_duration_ms: int = 0
    expected_faults: int = 0
    confirmed_faults: int = 0
    realtime: bool = False
    wall_start_ms: int | None = None
    wall_last_ms: int | None = None
    monitored_cycles: int = 0
    expected_executions: int = 0
    startup_safety_reads: int = 0

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


# 临时文件并行写入，只串行化最终替换。外部读写者也可能短暂占用 Windows 目标文件。
_CHECKPOINT_REPLACE_LOCK = threading.Lock()


def _publish_checkpoint(source: Path, destination: Path) -> None:
    for delay in (0.005, 0.01, 0.02, 0.04, 0.08, None):
        try:
            with _CHECKPOINT_REPLACE_LOCK:
                os.replace(source, destination)
            return
        except OSError as exc:
            if delay is None or getattr(exc, "winerror", None) not in (5, 32, 33):
                raise
            time.sleep(delay)


def _atomic_write_json(path: Path, payload: dict[str, object]) -> None:
    """线程安全原子落盘 JSON（唯一临时文件名 + fsync + os.replace + 异常清理）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    unique_tag = f"{os.getpid()}.{threading.get_ident()}.{uuid.uuid4().hex[:8]}"
    tmp_path = path.with_name(f"{path.name}.{unique_tag}.tmp")
    content = json.dumps(payload, ensure_ascii=False, indent=2)
    try:
        with tmp_path.open("w", encoding="utf-8") as fh:
            fh.write(content)
            fh.flush()
            os.fsync(fh.fileno())
        _publish_checkpoint(tmp_path, path)
    except BaseException:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


def _load_site_patrol_spec(site_config_path: Path) -> SitePatrolSpec:
    """读取目标站点声明式配置中的 patrol.map_id 与 waypoints 航点清单。"""
    raw = yaml.safe_load(Path(site_config_path).read_text(encoding="utf-8")) or {}
    patrol = raw.get("patrol") or {}
    if "map_id" not in patrol:
        raise ValueError(f"站点配置 {site_config_path} 缺少 patrol.map_id 定义")
    map_id = int(patrol["map_id"])
    waypoints_raw = patrol.get("waypoints") or []
    waypoints = tuple(
        int(item["target_id"])
        for item in waypoints_raw
        if isinstance(item, dict) and "target_id" in item
    )
    if not waypoints:
        raise ValueError(f"站点配置 {site_config_path} 缺少有效的 patrol.waypoints 航点定义")
    return SitePatrolSpec(map_id=map_id, waypoints=waypoints)


def _build_injection_schedule(
    total_cycles: int,
    *,
    inject_planned_faults: bool,
    inject_manual_interventions: bool,
) -> tuple[set[int], set[int], set[int]]:
    """构造过滤 >= 1 且三类严格互斥的故障/急停/人工接管注入周期集合。"""
    occupied: set[int] = set()

    def _claim(candidates: list[int]) -> set[int]:
        claimed: set[int] = set()
        for raw in candidates:
            if raw < 1 or raw > total_cycles:
                continue
            chosen: int | None = None
            for offset in range(total_cycles):
                for probe in (raw + offset, raw - offset):
                    if 1 <= probe <= total_cycles and probe not in occupied:
                        chosen = probe
                        break
                if chosen is not None:
                    break
            if chosen is not None:
                occupied.add(chosen)
                claimed.add(chosen)
        return claimed

    estop_cycles = (
        _claim([total_cycles // 2]) if inject_manual_interventions else set()
    )
    fault_cycles = (
        _claim([total_cycles // 3, (2 * total_cycles) // 3])
        if inject_planned_faults
        else set()
    )
    takeover_cycles = (
        _claim([total_cycles // 4, (3 * total_cycles) // 4])
        if inject_manual_interventions
        else set()
    )
    return fault_cycles, takeover_cycles, estop_cycles


def _set_signal_lamp(signal_port: Any, phase: LampPhase, timestamp_ms: int) -> bool:
    """兼容 FakeSignalSourcePort 与 MockSignalSourceAdapter 的模拟灯态注入。"""
    set_phase = getattr(signal_port, "set_phase", None)
    if callable(set_phase):
        set_phase(phase, timestamp_ms=timestamp_ms)
        return True
    # 兼容内存灯源的可写字段，不执行外部端口的属性 getter，也不吞掉实际写入错误。
    try:
        lamp = inspect.getattr_static(signal_port, "lamp")
    except AttributeError:
        return False
    if isinstance(lamp, property) and lamp.fset is None:
        return False
    signal_port.lamp = SignalLampState(phase=phase, timestamp_ms=timestamp_ms)
    return True


def _supports_auto_estop_reset(safety_port: Any) -> bool:
    return hasattr(safety_port, "reset_all_estop_and_alerts") or hasattr(
        safety_port, "emergency"
    )


def _reset_safety_estop(safety_port: Any) -> bool:
    """兼容 FakeSafetyPort 与 SimSafetyAdapter 的演练急停复位（真机端口不伪造自动释放）。"""
    if hasattr(safety_port, "reset_all_estop_and_alerts"):
        safety_port.reset_all_estop_and_alerts()
        return True
    if hasattr(safety_port, "emergency"):
        safety_port.emergency = EmergencyState()
        return True
    return False


def _wait_for_audit_io(
    operation: Callable[[], int], deadline: float, cancelled: threading.Event
) -> int | None:
    """等待到本轮截止时间。同步端口可能阻塞，超时后隔离它，不等待后台调用退出。"""
    result: Future[int | None] = Future()

    def invoke() -> None:
        if cancelled.is_set() or time.perf_counter() >= deadline:
            cancelled.set()
            result.set_result(None)
            return
        try:
            result.set_result(operation())
        except BaseException as exc:  # noqa: BLE001 - 包括 KeyboardInterrupt，交给主线程统一收尾
            result.set_exception(exc)

    try:
        threading.Thread(target=invoke, name="soak-audit", daemon=True).start()
        done, _ = wait([result], timeout=max(0.0, deadline - time.perf_counter()))
    except KeyboardInterrupt:
        cancelled.set()
        raise
    # Windows 的唤醒粒度可能大于剩余预算。迟到的异常也不能触发下一次补传。
    if not done or time.perf_counter() >= deadline:
        cancelled.set()
        return None
    return result.result()


def _sync_audit_multi_batch(
    audit_port: Any,
    *,
    keep_online_at_end: bool = False,
    max_batches: int = MAX_AUDIT_SYNC_BATCHES,
    timeout_sec: float = MAX_AUDIT_SYNC_WALL_SEC,
    timed_out: threading.Event | None = None,
) -> int:
    """所有批次共用一个墙钟预算。只累计截止前返回的补传确认。"""
    deadline = time.perf_counter() + timeout_sec
    cancelled = timed_out if timed_out is not None else threading.Event()
    total_synced = 0

    def expired() -> bool:
        if time.perf_counter() >= deadline:
            cancelled.set()
        return cancelled.is_set()

    def drain() -> int:
        nonlocal total_synced
        before = int(audit_port.pending_count())
        for _ in range(max_batches):
            if expired() or before <= 0:
                break
            synced = int(audit_port.sync_pending())
            if expired() or synced <= 0:
                break
            total_synced += synced
            after = int(audit_port.pending_count())
            if expired() or after >= before:
                break
            before = after
        return total_synced

    if max_batches <= 0 or expired():
        return 0
    prev_online = getattr(audit_port, "online", None)
    if prev_online is not None:
        audit_port.online = True
    try:
        _wait_for_audit_io(drain, deadline, cancelled)
        return total_synced
    finally:
        if prev_online is not None and (not keep_online_at_end or cancelled.is_set()):
            audit_port.online = prev_online


def _resolve_executed_action_duration_ms(
    receipt: SyncExecutionReceipt | None,
    approved_actions: dict[str, ApprovedActionUnit],
    fallback_phase: LampPhase | None = None,
) -> int:
    """直接按本次真实执行回执的 receipt.action_id 解析动作时长，不依赖具体审计实现或假定相位。"""
    if receipt is not None and receipt.action_id in approved_actions:
        return int(approved_actions[receipt.action_id].duration_ms)
    if fallback_phase is not None:
        for unit in approved_actions.values():
            if unit.lamp_phase == fallback_phase:
                return int(unit.duration_ms)
    for unit in approved_actions.values():
        if unit.lamp_phase == LampPhase.ANY:
            return int(unit.duration_ms)
    return 6_000


def _dedup_nonempty(items: Sequence[str | None]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in items:
        if item and item not in seen:
            seen.add(item)
            result.append(item)
    return result


def _is_nav_terminal_state(state: NavTaskState) -> bool:
    return state in (NavTaskState.SUCCESS, NavTaskState.IDLE)


def _cleanup_owned_nav_tasks(
    nav_port: Any,
    owned_task_ids: list[str],
) -> tuple[list[str], list[str]]:
    """按生命周期核验并清理本运行器下发的自有导航任务，返回未清理任务与错误明细。"""
    remaining: list[str] = []
    errors: list[str] = []
    for tid in _dedup_nonempty(owned_task_ids):
        state: NavTaskState | None = None
        try:
            state = nav_port.get_task_state(tid)
        except Exception as exc:
            errors.append(f"nav.get_task_state({tid}) 异常: {type(exc).__name__}: {exc}")

        if state is not None and _is_nav_terminal_state(state):
            continue

        try:
            ok = nav_port.cancel_task(tid) is True
        except Exception as exc:
            remaining.append(tid)
            errors.append(f"nav.cancel_task({tid}) 异常: {type(exc).__name__}: {exc}")
            continue

        if not ok:
            remaining.append(tid)
            errors.append(f"nav.cancel_task({tid}) 未明确确认")

    owned_task_ids[:] = remaining
    return remaining, errors


def _try_patch_observer(
    stack: ExitStack,
    target: Any,
    attr_name: str,
    wrapper_fn: Callable[..., Any],
) -> bool:
    """安全挂载单次方法观测钩子；对不可动态打补丁的对象优雅降级返回 False。"""
    if not hasattr(target, attr_name):
        return False
    try:
        stack.enter_context(patch.object(target, attr_name, side_effect=wrapper_fn))
    except (AttributeError, TypeError):
        return False
    return True


def _safe_emergency_shutdown(
    orch: MissionOrchestrator,
    resolved_ports: dict[str, Any],
    now_ms: int,
    reason: str,
    *,
    tracked_nav_task_ids: Sequence[str] = (),
    motion_busy_hint: bool = False,
) -> ShutdownReceipt:
    """中断或异常终止时逐通道独立停机并按真实回执汇总状态。

    核心保障：
    1. 停机前按通道分别快照 `active_motion_id`、`active_trace_id`、`active_nav_task_id`
       及运行器追踪的自有导航任务列表（绝不用音频 trace 推断动作活跃）；
    2. 即使编排器或执行器在停音阶段抛错，仍逐通道独立保底调用动作复位与导航取消；
    3. 仅承认底层返回布尔 `True`，其余回执或抛错均如实写入 `ShutdownReceipt`，绝不伪造成功终态。
    """
    snap_motion_id: str | None = orch.executor.active_motion_id
    snap_trace_id: str | None = orch.executor.active_trace_id
    snap_nav_ids = _dedup_nonempty([orch.active_nav_task_id, *tracked_nav_task_ids])

    motion_port = resolved_ports["motion"]
    audio_port = resolved_ports["audio"]
    nav_port = resolved_ports["nav"]

    observed: dict[str, Any] = {
        "motion": None,
        "audio_tts": None,
        "audio_hal": None,
        "nav": {},
    }

    orig_reset_motion = motion_port.reset_motion
    orig_stop_tts = audio_port.stop_tts
    orig_stop_hal = audio_port.stop_hal_audio
    orig_cancel_nav = nav_port.cancel_task

    def _obs_reset_motion(motion_id: str = "") -> bool:
        try:
            res = orig_reset_motion(motion_id) is True
            observed["motion"] = ("ok", res)
            return res
        except Exception as exc:
            observed["motion"] = ("error", f"{type(exc).__name__}: {exc}")
            raise

    def _obs_stop_tts(trace_id: str) -> bool:
        try:
            res = orig_stop_tts(trace_id) is True
            observed["audio_tts"] = ("ok", res)
            return res
        except Exception as exc:
            observed["audio_tts"] = ("error", f"{type(exc).__name__}: {exc}")
            raise

    def _obs_stop_hal() -> bool:
        try:
            res = orig_stop_hal() is True
            observed["audio_hal"] = ("ok", res)
            return res
        except Exception as exc:
            observed["audio_hal"] = ("error", f"{type(exc).__name__}: {exc}")
            raise

    def _obs_cancel_nav(task_id: str) -> bool:
        try:
            res = orig_cancel_nav(task_id) is True
            observed["nav"][task_id] = ("ok", res)
            return res
        except Exception as exc:
            observed["nav"][task_id] = ("error", f"{type(exc).__name__}: {exc}")
            raise

    tracker = orch.executor if isinstance(orch.executor, _TrackingSyncExecutor) else None
    before = tracker.stop_calls if tracker is not None else 0
    orch_stop_error: str | None = None
    with ExitStack() as stack:
        _try_patch_observer(stack, motion_port, "reset_motion", _obs_reset_motion)
        _try_patch_observer(stack, audio_port, "stop_tts", _obs_stop_tts)
        _try_patch_observer(stack, audio_port, "stop_hal_audio", _obs_stop_hal)
        _try_patch_observer(stack, nav_port, "cancel_task", _obs_cancel_nav)
        try:
            orch.stop_current_execution("soak_runner", now_ms=now_ms, reason=reason)
        except Exception as exc:
            orch_stop_error = f"{type(exc).__name__}: {exc}"

    # 编排器在调用执行器前抛错时，不能把上一次演练的回执当作本次停机证据。
    stop_info = (
        tracker.last_stop_info if tracker is not None and tracker.stop_calls == before + 1 else None
    )
    if stop_info is not None:
        if observed["motion"] is None and "motion_reset" in stop_info:
            observed["motion"] = ("ok", stop_info["motion_reset"] is True)
        if observed["audio_hal"] is None and "hal_audio_stopped" in stop_info:
            observed["audio_hal"] = ("ok", stop_info["hal_audio_stopped"] is True)
        if observed["audio_tts"] is None and snap_trace_id and "tts_stopped" in stop_info:
            observed["audio_tts"] = ("ok", stop_info["tts_stopped"] is True)

    channels: dict[str, str] = {}
    errors: list[str] = []

    # 1) Motion 通道独立结算与保底（依赖独立 active_motion_id，绝不依赖 active_trace_id）
    motion_obs = observed["motion"]
    motion_needed = (
        snap_motion_id is not None or motion_busy_hint or orch_stop_error is not None
    )
    if motion_obs is None:
        if motion_needed:
            try:
                ok = motion_port.reset_motion(snap_motion_id or "") is True
                channels["motion"] = "stopped" if ok else "failed"
                if not ok:
                    errors.append("motion.reset_motion 未明确确认")
            except Exception as exc:
                channels["motion"] = "failed"
                errors.append(f"motion.reset_motion 异常: {type(exc).__name__}: {exc}")
        else:
            channels["motion"] = "not_active"
    else:
        kind, val = motion_obs
        if kind == "ok" and val:
            channels["motion"] = "stopped"
        else:
            channels["motion"] = "failed"
            detail = "未明确确认" if kind == "ok" else str(val)
            errors.append(f"motion.reset_motion 失败({detail})")

    # 2) Audio TTS 通道独立结算与保底
    tts_obs = observed["audio_tts"]
    if tts_obs is None:
        if snap_trace_id:
            try:
                ok = audio_port.stop_tts(snap_trace_id) is True
                channels["audio_tts"] = "stopped" if ok else "failed"
                if not ok:
                    errors.append(f"audio.stop_tts({snap_trace_id}) 未明确确认")
            except Exception as exc:
                channels["audio_tts"] = "failed"
                errors.append(f"audio.stop_tts 异常: {type(exc).__name__}: {exc}")
        else:
            channels["audio_tts"] = "not_active"
    else:
        kind, val = tts_obs
        if kind == "ok" and val:
            channels["audio_tts"] = "stopped"
        else:
            channels["audio_tts"] = "failed"
            detail = "未明确确认" if kind == "ok" else str(val)
            errors.append(f"audio.stop_tts 失败({detail})")

    # 3) Audio HAL 通道独立结算与保底
    hal_obs = observed["audio_hal"]
    if hal_obs is None:
        try:
            ok = audio_port.stop_hal_audio() is True
            channels["audio_hal"] = "stopped" if ok else "failed"
            if not ok:
                errors.append("audio.stop_hal_audio 未明确确认")
        except Exception as exc:
            channels["audio_hal"] = "failed"
            errors.append(f"audio.stop_hal_audio 异常: {type(exc).__name__}: {exc}")
    else:
        kind, val = hal_obs
        if kind == "ok" and val:
            channels["audio_hal"] = "stopped"
        else:
            channels["audio_hal"] = "failed"
            detail = "未明确确认" if kind == "ok" else str(val)
            errors.append(f"audio.stop_hal_audio 失败({detail})")

    # 4) Nav 通道逐任务独立结算与保底（覆盖编排器活跃任务 + 运行器追踪的所有未结任务）
    pending_nav: list[str] = []
    if not snap_nav_ids:
        channels["nav"] = "not_active"
    else:
        nav_any_attempted = False
        for tid in snap_nav_ids:
            if tid in observed["nav"]:
                nav_any_attempted = True
                kind, val = observed["nav"][tid]
                if not (kind == "ok" and val):
                    pending_nav.append(tid)
                    detail = "未明确确认" if kind == "ok" else str(val)
                    errors.append(f"nav.cancel_task({tid}) 失败({detail})")
                continue

            state: NavTaskState | None = None
            try:
                state = nav_port.get_task_state(tid)
            except Exception as exc:
                errors.append(f"nav.get_task_state({tid}) 异常: {type(exc).__name__}: {exc}")

            if state is not None and _is_nav_terminal_state(state):
                continue

            nav_any_attempted = True
            try:
                ok = nav_port.cancel_task(tid) is True
                if not ok:
                    pending_nav.append(tid)
                    errors.append(f"nav.cancel_task({tid}) 未明确确认")
            except Exception as exc:
                pending_nav.append(tid)
                errors.append(f"nav.cancel_task({tid}) 异常: {type(exc).__name__}: {exc}")

        if pending_nav:
            channels["nav"] = "failed"
        elif nav_any_attempted:
            channels["nav"] = "stopped"
        else:
            channels["nav"] = "not_active"

    if orch_stop_error is not None and not errors:
        errors.append(f"orch.stop_current_execution 异常: {orch_stop_error}")

    all_stopped = all(st in ("stopped", "not_active") for st in channels.values())
    return ShutdownReceipt(
        attempted=True,
        all_stopped=all_stopped,
        channels=channels,
        pending_nav_task_ids=pending_nav,
        errors=errors,
    )


def _format_shutdown_abort_reason(prefix: str, receipt: ShutdownReceipt) -> str:
    """严格根据真实停机回执生成终态中止说明，禁止在通道失败时谎称安全停机成功。"""
    if receipt.all_stopped:
        if receipt.errors:
            return f"{prefix}，各执行通道已确认停机（伴随附加告警: {'; '.join(receipt.errors)}）"
        return f"{prefix}，各执行通道已确认安全停机"
    return (
        f"{prefix}，安全停机未完全成功（channels={receipt.channels}, "
        f"errors={'; '.join(receipt.errors)}）"
    )


def _capture_runtime_snapshot_safe(
    orch: MissionOrchestrator,
    last_trusted_snap: dict[str, Any] | None,
) -> tuple[dict[str, Any], bool, str | None]:
    """读取编排器快照；审计端口不可读时保留本地可信指标并将待补传数显式置为 None。"""
    try:
        return orch.get_runtime_snapshot(), True, None
    except Exception as exc:
        err_msg = f"{type(exc).__name__}: {exc}"

    try:
        m = orch.metrics.snapshot()
        metrics_dict: dict[str, Any] = {
            "total_executions": m.total_executions,
            "successful_executions": m.successful_executions,
            "sync_skew_samples": m.sync_skew_samples,
            "sync_skew_p95_ms": m.sync_skew_p95_ms,
            "worken_active_ms": m.worken_active_ms,
            "unknown_duration_ms": m.unknown_duration_ms,
            "fault_count": m.fault_count,
            "estop_count": m.estop_count,
            "manual_takeover_count": m.manual_takeover_count,
            "human_review_pending_count": m.human_review_pending_count,
        }
    except Exception:
        metrics_dict = (
            dict(last_trusted_snap["metrics"])
            if last_trusted_snap is not None and "metrics" in last_trusted_snap
            else {
                "total_executions": 0,
                "successful_executions": 0,
                "sync_skew_samples": 0,
                "sync_skew_p95_ms": 0.0,
                "worken_active_ms": 0,
                "fault_count": 0,
                "estop_count": 0,
                "manual_takeover_count": 0,
                "human_review_pending_count": 0,
            }
        )

    fallback_snap: dict[str, Any] = {
        "site_id": orch.config.site_id,
        "scene": orch.scene.value,
        "control_owner": orch.control_owner.value,
        "pending_audit_logs": None,
        "metrics": metrics_dict,
    }
    return fallback_snap, False, err_msg


def _window_worken_ms(orch: MissionOrchestrator, end_ms: int) -> int:
    """已结算的动作照计，末笔仅计受理后落入窗口的部分，不改变编排器运行状态。"""
    # S02 在双受理时先计整笔计划时长，停止或接替时再扣回。
    # 公开快照未提供在途区间，故与编排器同锁读取，避免重复扣减已结算的动作。
    with orch._lock:
        total = orch.metrics.worken_active_ms
        start = orch._active_worken_start_ms
        planned = orch._active_worken_planned_ms
    if start is None:
        return total  # 未知启动时长已由 S02 单列。
    return total - planned + min(planned, max(0, end_ms - start))


def _matches_queue_receipt(
    receipts: list[AuditLogEntry], record: QueueCallRecord,
    speech: tuple[bool, str, str] | None, called_at: int,
) -> bool:
    if len(receipts) != 1 or not speech or not speech[0] or not speech[1]:
        return False
    entry = receipts[0]
    # 当前编排器只在摘要中写票号，核对完整字段，避免 S0018 匹配 S00180。
    return (
        entry.result == "CALLED"
        and entry.trace_id == speech[1]
        and entry.timestamp_ms == called_at
        and entry.metadata.get("window_id") == record.window_id
        and entry.summary.startswith(f"叫号 {record.ticket_no} -> ")
    )


def _worken_ms_to_floored_hours(worken_ms: int) -> float:
    """将毫秒工时向下截断为 4 位小数小时展示值，确保短步长报表绝不因四舍五入越过墙钟上限。"""
    return ((max(0, int(worken_ms)) * 10_000) // 3_600_000) / 10_000.0


class _CoverageFailure(RuntimeError):
    """本轮缺少可核实的时序或巡检证据，不允许继续派发任务。"""


class _ObservedSafety:
    """统计安全状态读取与新快照。端口读取次数不等同于 HDS 网络请求数。"""

    def __init__(self, port: Any) -> None:
        self.port = port
        self.state_reads = 0
        self.alert_reads = 0
        self._snapshot_seq = 0
        # 旧端口必须继续走独立的急停状态和告警读取路径。
        if callable(getattr(port, "get_safety_snapshot", None)):
            self.get_safety_snapshot = self._read_snapshot

    def __getattr__(self, name: str) -> Any:
        return getattr(self.port, name)

    def _read_snapshot(self) -> Any:
        # ROS 更新和 ACK 也可能推进版本。先看本轮读取前的缓存，不额外请求设备。
        peek = getattr(self.port, "peek_safety_snapshot", None)
        if self._snapshot_seq and callable(peek):
            cached_seq = getattr(peek(), "snapshot_seq", None)
            if type(cached_seq) is int:
                self._snapshot_seq = max(self._snapshot_seq, cached_seq)

        snapshot = self.port.get_safety_snapshot()
        seq = getattr(snapshot, "snapshot_seq", None)
        if type(seq) is int and seq > self._snapshot_seq:
            self._snapshot_seq = seq
            if (
                isinstance(snapshot, getattr(models, "SafetySnapshot", object))
                and getattr(snapshot, "healthy", None) is True
                and isinstance(getattr(snapshot, "emergency_state", None), EmergencyState)
            ):
                self.state_reads += 1
                self.alert_reads += 1
        # 原样交给编排器处置，含失联、倒序及重复快照。
        return snapshot

    def get_emergency_state(self) -> EmergencyState:
        state = self.port.get_emergency_state()
        self.state_reads += 1
        return state

    def get_active_alerts(self) -> Any:
        alerts = self.port.get_active_alerts()
        self.alert_reads += 1
        return alerts


def run_soak_test(
    cfg: SoakConfig,
    *,
    ports: dict[str, Any] | None = None,
    vision_feed_fn: Callable[[int, int], None] | None = None,
    vision_clock: ReplayClock | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    wall_time_fn: Callable[[], float] = time.time,
) -> SoakSummary:
    """执行连续压测并返回基于 MissionOrchestrator.get_runtime_snapshot() 汇总的压测报告。

    回放时将同一个 vision_clock 传给感知服务和配时器的 clock_ms_fn。
    由压测器按业务步骤推进，不能用待校验帧的时间戳校准当前时间。
    传入 vision_feed_fn 的每轮配时都应得到有效推荐，降级会计入非预期失败。
    """
    if vision_clock is None:
        vision_clock = ReplayClock()
    if cfg.duration_sec <= 0:
        raise ValueError("duration_sec 必须大于 0")
    if not math.isfinite(cfg.audit_sync_timeout_sec) or cfg.audit_sync_timeout_sec <= 0:
        raise ValueError("audit_sync_timeout_sec 必须是大于 0 的有限数")

    patrol_spec = _load_site_patrol_spec(cfg.site_config_path)
    orch, resolved_ports = build_scenario_orchestrator(
        cfg.site_config_path,
        online_audit=False,
        port_overrides=ports,
    )
    min_poll_sec = float(orch.config.polling_guard.alert_poll_interval_sec)
    if cfg.step_interval_sec < min_poll_sec:
        raise ValueError(
            f"step_interval_sec={cfg.step_interval_sec} 低于安全轮询下限 {min_poll_sec}s"
        )

    bound_port_types = {k: type(v).__name__ for k, v in resolved_ports.items()}
    audit_ids: set[str] = set()
    queue_receipts: list[AuditLogEntry] = []
    audit_write_rejections = 0
    raw_audit = resolved_ports["audit"]
    audit_cancelled = threading.Event()

    class _ObservedAudit:
        def __getattr__(self, name: str) -> Any:
            return getattr(raw_audit, name)

        def pending_count(self) -> int | None:
            if audit_cancelled.is_set():
                return None
            # 编排器快照会独立查询余量，不能让它在补传结束后再次无限等待。
            deadline = time.perf_counter() + cfg.audit_sync_timeout_sec
            pending = _wait_for_audit_io(raw_audit.pending_count, deadline, audit_cancelled)
            if audit_cancelled.is_set():
                raise TimeoutError("快照读取审计余量超时")
            return pending

        def append_event(self, entry: Any) -> bool:
            nonlocal audit_write_rejections
            if audit_cancelled.is_set():
                # 停机时端口可能仍持锁，未写入的记录必须显式计为拒写。
                audit_write_rejections += 1
                return False
            try:
                written = raw_audit.append_event(entry)
            except Exception:
                audit_write_rejections += 1
                raise
            if written is True:
                if entry.category == "queue_call" and entry.event_id not in audit_ids:
                    queue_receipts.append(entry)
                audit_ids.add(entry.event_id)
            elif entry.event_id not in audit_ids:
                # A prior successful write in this run proves an idempotent duplicate;
                # an unproved duplicate cannot justify acceptance.
                audit_write_rejections += 1
            return written

    orch._audit = _ObservedAudit()
    safety = _ObservedSafety(resolved_ports["safety"])
    orch._safety = safety

    # 虚拟时钟模式注入确定性微抖动时钟；realtime 模式使用真实单调时钟
    skew_pattern_ms = (25.0, 45.0, 60.0, 80.0, 95.0, 110.0, 130.0, 155.0, 185.0, 220.0)
    skew_state = {"idx": 0, "phase": 0, "base_ms": 1_000_000.0}

    def _sim_monotonic_ms() -> float:
        if skew_state["phase"] == 0:
            skew_state["phase"] = 1
            return skew_state["base_ms"]
        skew_state["phase"] = 0
        delta = skew_pattern_ms[skew_state["idx"] % len(skew_pattern_ms)]
        skew_state["idx"] += 1
        val = skew_state["base_ms"] + delta
        skew_state["base_ms"] += 1_000.0
        return val

    # 只包裹本次运行的引用，不改变调用方端口或报告中的实际端口类型。
    resolved_ports = {
        **resolved_ports,
        "motion": _StrictStopPort(resolved_ports["motion"]),
        "audio": _StrictStopPort(resolved_ports["audio"]),
    }
    tracking_executor = _TrackingSyncExecutor(
        motion_port=resolved_ports["motion"],
        audio_port=resolved_ports["audio"],
        polling_guard=orch.config.polling_guard,
        prefer_offline_audio=orch.config.prefer_offline_audio,
        monotonic_ms_fn=_sim_monotonic_ms if not cfg.realtime else None,
    )
    orch.executor = tracking_executor

    started_tracemalloc = False
    if cfg.track_memory and not tracemalloc.is_tracing():
        tracemalloc.start()
        started_tracemalloc = True

    def _read_mem_kib() -> tuple[float, float]:
        if not cfg.track_memory or not tracemalloc.is_tracing():
            return 0.0, 0.0
        cur_b, peak_b = tracemalloc.get_traced_memory()
        return round(cur_b / 1024.0, 2), round(peak_b / 1024.0, 2)

    mem_start_kib, _ = _read_mem_kib()

    try:
        wall_start_ms = int(wall_time_fn() * 1000) if cfg.realtime else None
        wall_last_ms = wall_start_ms
        start_ms = wall_start_ms if wall_start_ms is not None else 1_000_000
        vision_clock.now_ms = start_ms
        check_start_mono = monotonic_fn() if cfg.realtime else 0.0
        self_check = orch.run_self_check(now_ms=start_ms, operator_id="soak_runner")
        if not self_check.passed:
            raise RuntimeError(f"压测启动自检失败: {self_check.details}")
        startup_safety_reads = safety.state_reads

        step_ms = round(cfg.step_interval_sec * 1000)
        duration_ms = cfg.duration_sec * 1000
        total_cycles, trailing_ms = divmod(duration_ms, step_ms)
        if not total_cycles:
            raise ValueError("duration_sec must cover at least one work cycle")
        horizon_complete = False
        expected_queue_calls = 0
        missing_queue_calls = 0
        snapshot_every_cycles = max(
            1, int(cfg.snapshot_interval_sec // cfg.step_interval_sec)
        )

        fault_cycles, takeover_cycles, estop_cycles = _build_injection_schedule(
            total_cycles,
            inject_planned_faults=cfg.inject_planned_faults,
            inject_manual_interventions=cfg.inject_manual_interventions,
        )

        approved_actions = load_approved_actions(APPROVED_ACTIONS_YAML)
        periodic_snapshots: list[dict[str, object]] = []
        failure_notes: list[str] = []
        unavailable_cycle_ids: set[int] = set()
        owned_nav_task_ids: list[str] = []
        patrol_waypoint_idx = 0
        hall_audio_failures = 0
        queue_audio_failures = 0
        nav_cleanup_failures = 0
        unexpected_failures = 0
        consecutive_failures = 0
        offline_sync_recovered_total = 0
        monitored_cycles = 0
        expected_executions = 0
        completed_cycles = 0
        in_progress_cycle: int | None = None
        interrupted = False
        run_status: RunStatus = "running"
        abort_reason = ""
        overrun_cycles = 0
        skipped_catchup_cycles = 0
        unsupported_fault_injections = 0
        confirmed_faults = 0
        worken_at_deadline: int | None = None
        shutdown_receipt = ShutdownReceipt()
        last_trusted_snap: dict[str, Any] | None = None

        mono_origin = monotonic_fn()
        if cfg.realtime:
            # 自检与准备不占压测窗口；后续所有业务时间只叠加单调经过时间。
            if not math.isfinite(mono_origin - check_start_mono) or mono_origin < check_start_mono:
                raise ValueError("启动自检期间单调时钟异常")
            start_ms += round((mono_origin - check_start_mono) * 1000)
        action_busy_until_ms = start_ms
        prev_now_ms = start_ms
        now_mono = mono_origin
        next_target_mono = mono_origin + step_ms / 1000

        def _realtime_tick(target: float, *, tail: bool = False) -> int:
            nonlocal now_mono, wall_last_ms, next_target_mono
            nonlocal overrun_cycles, skipped_catchup_cycles
            now = monotonic_fn()
            if not math.isfinite(now) or now < now_mono:
                raise _CoverageFailure("单调时钟异常")
            if now < target:
                sleep_fn(target - now)
                now = monotonic_fn()
            elif not tail:
                overrun_cycles += 1
                # 业务阻塞超时后重锚，禁止突发追赶。
                next_target_mono = now
            if not math.isfinite(now) or now < target:
                raise _CoverageFailure("单调时钟未覆盖目标时段")

            elapsed_ms = round((now - mono_origin) * 1000)
            logical_ms = start_ms + elapsed_ms
            prev_wall = wall_last_ms
            wall_now = wall_time_fn()
            if not math.isfinite(wall_now):
                raise _CoverageFailure("墙钟读数无效")
            wall_last_ms = int(wall_now * 1000)
            # 保存原始墙钟供对照，绝不用 prev+1 拼凑时间或加快轮询。
            if prev_wall is None or wall_last_ms < prev_wall:
                raise _CoverageFailure(f"墙钟回拨: {prev_wall} -> {wall_last_ms}")
            if abs(wall_last_ms - logical_ms) >= min_poll_sec * 1000:
                raise _CoverageFailure("墙钟与单调时钟偏差达到巡检最小间隔")
            # 即便睡过头后重锚，整拍丢失也不能用窗口外的动作补齐。
            if not tail:
                missed = elapsed_ms // step_ms - (completed_cycles + 1)
                if missed > 0:
                    skipped_catchup_cycles += missed
                    raise _CoverageFailure(f"巡检覆盖丢失 {missed} 个周期")
            now_mono = now
            return logical_ms

        def _record_unexpected(cycle_no: int, message: str) -> None:
            nonlocal unexpected_failures
            unexpected_failures += 1
            if cycle_no >= 1:
                unavailable_cycle_ids.add(cycle_no)
            if len(failure_notes) < MAX_FAILURE_NOTES:
                failure_notes.append(f"cycle={cycle_no}: {message}")

        def _is_externally_locked_or_human() -> bool:
            return orch.control_owner == ControlOwner.HUMAN or orch.scene in (
                SceneMode.MANUAL_OVERRIDE,
                SceneMode.ESTOP,
                SceneMode.FAULT,
                SceneMode.PAUSED,
            )

        @contextmanager
        def _planned_stop(kind: OwnedLockKind) -> Iterator[None]:
            """仅认可本次演练的回执。失败时先退出演练，再走统一异常停机。"""
            before = tracking_executor.stop_calls
            nav_id = orch.active_nav_task_id if kind != "planned_fault" else None
            observed: dict[str, bool] = {}

            def watch(stack: ExitStack, port: Any, method: str) -> None:
                original = getattr(port, method)
                observed[method] = False

                def invoke(*args: Any, **kwargs: Any) -> bool:
                    ok = original(*args, **kwargs)
                    task = args[0] if args else kwargs.get("task_id")
                    if method != "cancel_task" or task == nav_id:
                        observed[method] = ok is True
                    return ok

                if not _try_patch_observer(stack, port, method, invoke):
                    raise _PlannedStopFailure(f"{kind} 无法验证 {method}")

            try:
                with ExitStack() as stack:
                    if nav_id:
                        watch(stack, resolved_ports["nav"], "cancel_task")
                    if kind == "planned_estop":
                        watch(stack, resolved_ports["safety"], "trigger_software_estop")
                    yield
            except Exception as exc:
                raise _PlannedStopFailure(f"{kind} 停机异常 {exc}") from exc

            if tracking_executor.stop_calls != before + 1:
                raise _PlannedStopFailure(f"{kind} 缺少唯一的本次停机回执")
            info = tracking_executor.last_stop_info or {}
            for key in ("motion_reset", "tts_stopped", "hal_audio_stopped"):
                observed[key] = info.get(key) is True
            failed = [name for name, ok in observed.items() if not ok]
            if failed:
                raise _PlannedStopFailure(f"{kind} 停机未确认 {', '.join(failed)}")

        def _try_recover_if_locked(
            cycle_no: int,
            now_ts: int,
            *,
            owned_lock_kind: OwnedLockKind | None = None,
            expected_scene: SceneMode | None = None,
            takeovers_before: int | None = None,
            estops_before: int | None = None,
            note: str = "",
        ) -> bool:
            """受控公共恢复入口：仅允许恢复本次运行显式发起且归属可确认的计划演练锁定。"""
            if owned_lock_kind is None:
                # 严禁自动撤销外部人工接管或归属无法确认的锁定（Critical 1）
                return False

            if expected_scene is not None and orch.scene != expected_scene:
                return False

            snap_metrics = orch.metrics.snapshot()
            if owned_lock_kind == "planned_fault":
                if orch.control_owner != ControlOwner.AUTO:
                    return False
                if (
                    takeovers_before is not None
                    and snap_metrics.manual_takeover_count != takeovers_before
                ):
                    return False
                if estops_before is not None and snap_metrics.estop_count != estops_before:
                    return False
            elif owned_lock_kind == "planned_takeover":
                if (
                    takeovers_before is not None
                    and snap_metrics.manual_takeover_count != takeovers_before + 1
                ):
                    return False
                if estops_before is not None and snap_metrics.estop_count != estops_before:
                    return False
            elif owned_lock_kind == "planned_estop":
                if estops_before is not None and snap_metrics.estop_count != estops_before + 1:
                    return False
                if (
                    takeovers_before is not None
                    and snap_metrics.manual_takeover_count != takeovers_before
                ):
                    return False

            try:
                return bool(
                    orch.confirm_recovery(
                        "soak_op",
                        note or f"计划内演练({owned_lock_kind})受控恢复",
                        now_ms=now_ts,
                    )
                )
            except Exception as exc:
                _record_unexpected(cycle_no, f"计划演练恢复异常: {exc}")
                return False

        def _run_emergency_shutdown(prefix_reason: str) -> None:
            nonlocal shutdown_receipt, abort_reason
            if shutdown_receipt.attempted:
                return
            receipt = _safe_emergency_shutdown(
                orch,
                resolved_ports,
                prev_now_ms,
                prefix_reason,
                tracked_nav_task_ids=owned_nav_task_ids,
                motion_busy_hint=(prev_now_ms < action_busy_until_ms),
            )
            shutdown_receipt = receipt
            if receipt.all_stopped:
                owned_nav_task_ids.clear()
            else:
                _record_unexpected(
                    completed_cycles,
                    f"安全停机未完全成功: channels={receipt.channels}, "
                    f"errors={'; '.join(receipt.errors)}",
                )
            abort_reason = _format_shutdown_abort_reason(prefix_reason, receipt)

        def _drain_audit(*, final: bool) -> None:
            nonlocal offline_sync_recovered_total
            try:
                offline_sync_recovered_total += _sync_audit_multi_batch(
                    raw_audit,
                    keep_online_at_end=final,
                    timeout_sec=cfg.audit_sync_timeout_sec,
                    timed_out=audit_cancelled,
                )
            except Exception as exc:
                stage = "终态" if final else "周期"
                _record_unexpected(
                    completed_cycles, f"{stage}审计补传异常 {type(exc).__name__}: {exc}"
                )

        def _confirmed_worken(elapsed_ms: int) -> int:
            if worken_at_deadline is not None:
                return worken_at_deadline
            return _window_worken_ms(orch, start_ms + elapsed_ms)

        def _build_summary(final_snap: dict[str, Any]) -> SoakSummary:
            metrics = final_snap["metrics"]
            total_exec = int(metrics["total_executions"])
            succ_exec = int(metrics["successful_executions"])
            exec_rate = round(succ_exec / total_exec, 4) if total_exec else 1.0

            elapsed_ms = completed_cycles * step_ms + (trailing_ms if horizon_complete else 0)
            elapsed_sec = elapsed_ms / 1000
            done_unavail = sum(
                1 for cid in unavailable_cycle_ids if cid <= completed_cycles
            )
            # 异常终止时只报告已证实可用的比例，未测周期不算可用。
            basis = total_cycles if run_status in ("aborted", "interrupted") else completed_cycles
            avail_ratio = round((completed_cycles - done_unavail) / basis, 4) if basis else 0.0
            worken_ms = _confirmed_worken(elapsed_ms)

            actual_mono_sec = round(max(0.0, monotonic_fn() - mono_origin), 3)
            mem_cur, mem_peak = _read_mem_kib()
            mem_growth = round(mem_cur - mem_start_kib, 2) if cfg.track_memory else 0.0

            raw_pending = final_snap.get("pending_audit_logs")
            pending_end: int | None = int(raw_pending) if raw_pending is not None else None
            if pending_end is None:
                audit_drain_status: AuditDrainStatus = "unknown"
            elif pending_end == 0:
                audit_drain_status = "drained"
            elif cfg.require_audit_drain:
                audit_drain_status = "pending_backlog"
            else:
                audit_drain_status = "pending_offline"

            return SoakSummary(
                site_id=str(final_snap["site_id"]),
                run_status=run_status,
                abort_reason=abort_reason,
                planned_duration_sec=cfg.duration_sec,
                simulated_elapsed_sec=elapsed_sec,
                actual_monotonic_elapsed_sec=actual_mono_sec,
                total_cycles=total_cycles,
                completed_cycles=completed_cycles,
                in_progress_cycle=in_progress_cycle,
                interrupted=interrupted,
                overrun_cycles=overrun_cycles,
                skipped_catchup_cycles=skipped_catchup_cycles,
                unsupported_fault_injections=unsupported_fault_injections,
                snapshots_collected=len(periodic_snapshots),
                total_executions=total_exec,
                successful_executions=succ_exec,
                execution_success_rate=exec_rate,
                unavailable_cycles=done_unavail,
                availability_ratio=avail_ratio,
                unexpected_failures=unexpected_failures,
                worken_active_ms=worken_ms,
                unknown_duration_ms=int(metrics.get("unknown_duration_ms", 0)),
                expected_faults=len(fault_cycles),
                confirmed_faults=confirmed_faults,
                worken_active_hours=_worken_ms_to_floored_hours(worken_ms),
                sync_skew_samples=int(metrics["sync_skew_samples"]),
                sync_skew_p95_ms=float(metrics["sync_skew_p95_ms"]),
                fault_count=int(metrics["fault_count"]),
                estop_count=int(metrics["estop_count"]),
                manual_takeover_count=int(metrics["manual_takeover_count"]),
                human_review_pending_count=int(metrics["human_review_pending_count"]),
                pending_audit_logs_end=pending_end,
                offline_sync_recovered_total=offline_sync_recovered_total,
                safety_polls_executed=safety.state_reads,
                startup_safety_reads=startup_safety_reads,
                monitored_cycles=monitored_cycles,
                expected_executions=expected_executions,
                realtime=cfg.realtime,
                wall_start_ms=wall_start_ms,
                wall_last_ms=wall_last_ms,
                memory_start_kib=mem_start_kib,
                memory_end_kib=mem_cur,
                memory_peak_kib=mem_peak,
                memory_growth_kib=mem_growth,
                require_audit_drain=cfg.require_audit_drain,
                audit_drain_status=audit_drain_status,
                final_scene=str(final_snap.get("scene", orch.scene.value)),
                final_control_owner=str(
                    final_snap.get("control_owner", orch.control_owner.value)
                ),
                hall_audio_failures=hall_audio_failures,
                queue_audio_failures=queue_audio_failures,
                nav_cleanup_failures=nav_cleanup_failures,
                shutdown_status=shutdown_receipt.to_dict(),
                bound_port_types=dict(bound_port_types),
                failure_notes=list(failure_notes),
                periodic_snapshots=list(periodic_snapshots),
                audit_write_rejections=audit_write_rejections,
                audit_unique_writes=len(audit_ids),
                expected_queue_calls=expected_queue_calls,
                missing_queue_calls=missing_queue_calls,
            )

        def _check_last_speak_failure(
            cycle_no: int,
            speak_calls_before: int,
            business_label: str,
        ) -> bool:
            if tracking_executor.speak_calls <= speak_calls_before:
                return False
            res = tracking_executor.last_speak_result
            if res is None:
                return False
            ok, trace_id, audio_mode = res
            if not ok:
                _record_unexpected(
                    cycle_no,
                    f"{business_label}语音播报失败(audio_mode={audio_mode}, trace_id={trace_id})",
                )
                return True
            return False

        def _execute_regular_workload(cycle_no: int, now_ts: int) -> None:
            nonlocal expected_queue_calls, missing_queue_calls, expected_executions
            nonlocal action_busy_until_ms, patrol_waypoint_idx
            nonlocal hall_audio_failures, queue_audio_failures, nav_cleanup_failures

            if now_ts >= action_busy_until_ms:
                expected_executions += 1
                phase = LampPhase.RED if cycle_no % 2 == 0 else LampPhase.GREEN
                lamp_injected = _set_signal_lamp(
                    resolved_ports["signal"], phase, now_ts - 100
                )
                # 可设灯模拟源测试人工指令相位协同；外部只读信号源由其实际相位直接驱动仲裁
                cmd = (
                    AuthorizedCommand(
                        command_id=f"soak_cmd_{cycle_no}",
                        operator_id="soak_op",
                        target_phase=phase,
                        issued_at_ms=now_ts,
                    )
                    if lamp_injected
                    else None
                )
                # 先封住常规重发：若调用抛错或时序非法，不能假定底层尚未受理。
                action_busy_until_ms = math.inf
                dec = orch.handle_traffic_publicity_step(now_ms=now_ts, command=cmd)
                receipt = dec.receipt
                fully_accepted = (
                    dec.executed
                    and receipt is not None
                    and receipt.motion_accepted
                    and receipt.audio_accepted
                )
                any_channel_started = receipt is not None and (
                    receipt.motion_accepted or receipt.audio_accepted
                )
                # 保守占用保护（High-3 + Medium-3）：只要任一执行子通道已启动，按真实
                # receipt.action_id 时长保留占用窗口，防止未确认结束前重复下发。
                if any_channel_started:
                    dur_ms = _resolve_executed_action_duration_ms(
                        receipt, approved_actions, phase if lamp_injected else None
                    )
                    # 不混用执行器绝对单调时刻与站点时间。即使动作/语音时钟
                    # 回拨，执行器仍提供单调耗时用于保护；工时仍由 S02 单列未知。
                    delay_ms = receipt.dispatch_delay_ms
                    if not math.isfinite(delay_ms) or delay_ms < 0:
                        raise ValueError("宣传受理延迟无效，禁止盲目重发")
                    guard_start_ms = now_ts + math.ceil(delay_ms)
                    if cfg.realtime:
                        # 覆盖执行器之外的等待，取同一压测时基下更晚的返回时点。
                        returned = monotonic_fn()
                        if not math.isfinite(returned) or returned < now_mono:
                            raise ValueError("宣传受理期间单调时钟异常，禁止盲目重发")
                        returned_ms = start_ms + math.ceil((returned - mono_origin) * 1000)
                        guard_start_ms = max(guard_start_ms, returned_ms)
                    action_busy_until_ms = guard_start_ms + dur_ms
                    if not cfg.realtime:
                        # 串行业务从本轮宣传回执时刻往后排，保留偏斜样本及原始轮询节拍。
                        # 不钳制编排层时间，真正的回拨仍由工时核算单独记录。
                        now_ts = guard_start_ms
                elif not dec.executed:
                    action_busy_until_ms = now_ts

                if not fully_accepted:
                    _record_unexpected(
                        cycle_no,
                        f"常规宣传未完整成功(executed={dec.executed}, reason={dec.reason})",
                    )
                    _try_recover_if_locked(cycle_no, now_ts, owned_lock_kind=None)
                    if _is_externally_locked_or_human():
                        return

            if cycle_no % 12 == 0:
                std_case = STANDARD_HALL_QA_CASES[
                    (cycle_no // 12) % len(STANDARD_HALL_QA_CASES)
                ]
                calls_before = tracking_executor.speak_calls
                orch.handle_hall_query(
                    HallQueryRequest(
                        query_text=std_case.query_text,
                        session_id=f"soak_hall_{cycle_no}",
                        timestamp_ms=now_ts + 50,
                    )
                )
                if _check_last_speak_failure(cycle_no, calls_before, "大厅标准问答"):
                    hall_audio_failures += 1

            if cycle_no % 60 == 0:
                oos_case = OUT_OF_SCOPE_HALL_QA_CASES[
                    (cycle_no // 60) % len(OUT_OF_SCOPE_HALL_QA_CASES)
                ]
                calls_before = tracking_executor.speak_calls
                orch.handle_hall_query(
                    HallQueryRequest(
                        query_text=oos_case.query_text,
                        session_id=f"soak_oos_{cycle_no}",
                        timestamp_ms=now_ts + 80,
                    )
                )
                if _check_last_speak_failure(cycle_no, calls_before, "大厅转人工兜底问答"):
                    hall_audio_failures += 1

            if cycle_no % 18 == 0:
                queue_port = resolved_ports["queue"]
                win_id = (
                    orch.config.windows[0].window_id
                    if orch.config.windows
                    else "W01"
                )
                via_api = (cycle_no // 18) % 2 == 1 and isinstance(queue_port, FakeQueueCallPort)
                expected_ticket = f"{'S' if via_api else 'M'}{cycle_no:04d}"
                expected_queue_calls += 1
                missing_queue_calls += 1  # 即使录入或取号抛错，也保留本轮缺测。
                if via_api:
                    # Only the built-in test double exposes a supported simulated API injection.
                    queue_port.queue.append(
                        QueueCallRecord(
                            ticket_no=expected_ticket,
                            window_id=win_id,
                            source=QueueSource.API,
                            timestamp_ms=now_ts + 90,
                        )
                    )
                else:
                    queue_port.submit_manual_call(
                        ticket_no=expected_ticket,
                        window_id=win_id,
                        operator_id="soak_staff",
                        timestamp_ms=now_ts + 90,
                    )
                calls_before = tracking_executor.speak_calls
                queue_receipts.clear()
                record = orch.handle_queue_call(now_ms=now_ts + 100)
                speech = tracking_executor.last_speak_result
                if _check_last_speak_failure(cycle_no, calls_before, "大厅叫号"):
                    queue_audio_failures += 1
                elif (
                    record is not None
                    and record.ticket_no == expected_ticket and record.window_id == win_id
                    and record.timestamp_ms == now_ts + 90
                    and tracking_executor.speak_calls == calls_before + 1
                    and _matches_queue_receipt(queue_receipts, record, speech, now_ts + 100)
                ):
                    missing_queue_calls -= 1
                else:
                    _record_unexpected(
                        cycle_no, f"计划票 {expected_ticket}/{win_id} 缺少匹配的叫号或受理回执"
                    )

            if cycle_no % 30 == 0:
                perc_port = resolved_ports["perception"]
                vision_clock.now_ms = now_ts + 120
                if vision_feed_fn is not None:
                    vision_feed_fn(cycle_no, vision_clock())
                elif hasattr(perc_port, "events"):
                    perc_port.events = [
                        VisionEvent(
                            event_type=EventType.NO_HELMET,
                            zone_id="jiangan_1f_ramp_zone",
                            track_id=f"anon_soak_{cycle_no}",
                            confidence=0.90,
                            timestamp_ms=vision_clock(),
                        )
                    ]
                vision_clock.now_ms = now_ts + 130
                orch.handle_vision_events(now_ms=vision_clock())
                vision_clock.now_ms = now_ts + 150
                recommendation = orch.handle_traffic_timing_step(
                    intersection_id="jiangan_sim_t_junction_01",
                    period_label="08:00-09:00",
                    now_ms=vision_clock(),
                )
                if (
                    vision_feed_fn is not None
                    and recommendation.recommended_plan_id == "NO_VALID_DATA"
                ):
                    _record_unexpected(cycle_no, "回放帧未产生有效配时推荐 (NO_VALID_DATA)")

            if cycle_no % 45 == 0:
                # 派发新航点前清理上一次尚未结束的自有导航任务，防止活跃任务泄漏（High-5）
                if owned_nav_task_ids:
                    failed_ids, nav_errs = _cleanup_owned_nav_tasks(
                        resolved_ports["nav"], owned_nav_task_ids
                    )
                    if failed_ids:
                        nav_cleanup_failures += len(failed_ids)
                        _record_unexpected(
                            cycle_no,
                            f"轮换巡逻航点前清理旧导航失败: {'; '.join(nav_errs)}",
                        )
                        return  # 保留旧任务与下一航点索引，待取消确认后才能轮换。

                target_id = patrol_spec.waypoints[
                    patrol_waypoint_idx % len(patrol_spec.waypoints)
                ]
                patrol_waypoint_idx += 1
                ok_nav, task_id = orch.dispatch_patrol_waypoint(
                    map_id=patrol_spec.map_id,
                    target_id=target_id,
                    operator_id="soak_op",
                    now_ms=now_ts + 170,
                )
                if ok_nav and task_id:
                    owned_nav_task_ids.append(task_id)
                elif not ok_nav:
                    _record_unexpected(
                        cycle_no,
                        f"周期性巡逻导航下发被拒绝(map_id={patrol_spec.map_id}, "
                        f"target_id={target_id})",
                    )

        pending_shutdown_prefix = ""
        checkpoint_write_error: OSError | None = None

        try:
            for cycle in range(1, total_cycles + 1):
                in_progress_cycle = cycle
                if cfg.realtime:
                    target = max(next_target_mono, now_mono + min_poll_sec)
                    now_ms = _realtime_tick(target)
                    next_target_mono += step_ms / 1000
                else:
                    now_ms = start_ms + cycle * step_ms
                # 实时阻塞可能令多个周期落在截止时间之后，先冻结窗口内的工时。
                if now_ms > start_ms + duration_ms and worken_at_deadline is None:
                    worken_at_deadline = _window_worken_ms(orch, start_ms + duration_ms)
                prev_now_ms = now_ms

                failures_before_cycle = unexpected_failures
                try:
                    # 1) 按 AimDK <= 0.2 Hz 节拍巡检安全与 HDS 告警状态
                    states, alerts = safety.state_reads, safety.alert_reads
                    triggered = orch.poll_safety_monitors(now_ms=now_ms)
                    # 已触发急停时编排器会直接返回，除此之外还须读到告警。
                    if safety.state_reads == states or (
                        not triggered and safety.alert_reads == alerts
                    ):
                        raise _CoverageFailure("本周期未完成实际安全巡检")
                    monitored_cycles += 1

                    # 2) 若当前已被外部人工接管或处于未确认归属锁定，严禁擅自恢复或下发自动业务
                    if _is_externally_locked_or_human():
                        unavailable_cycle_ids.add(cycle)
                    elif cycle in fault_cycles:
                        if _set_signal_lamp(
                            resolved_ports["signal"], LampPhase.RED, now_ms - 5_000
                        ):
                            unavailable_cycle_ids.add(cycle)
                            m_before = orch.metrics.snapshot()
                            with _planned_stop("planned_fault"):
                                dec = orch.handle_traffic_publicity_step(now_ms=now_ms)
                            if (
                                not dec.executed and orch.scene == SceneMode.FAULT
                                and orch.metrics.snapshot().fault_count == m_before.fault_count + 1
                            ):
                                confirmed_faults += 1
                            else:
                                _record_unexpected(
                                    cycle, "灯态超时故障注入未被编排器拦截"
                                )
                            if not _try_recover_if_locked(
                                cycle,
                                now_ms + 200,
                                owned_lock_kind="planned_fault",
                                expected_scene=SceneMode.FAULT,
                                takeovers_before=m_before.manual_takeover_count,
                                estops_before=m_before.estop_count,
                                note="计划内灯态超时故障演练恢复",
                            ):
                                _record_unexpected(
                                    cycle, "计划内故障恢复 confirm_recovery 失败或已被外部抢占"
                                )
                            action_busy_until_ms = now_ms + 200
                        else:
                            unsupported_fault_injections += 1
                            _execute_regular_workload(cycle, now_ms)
                    elif cycle in takeover_cycles:
                        unavailable_cycle_ids.add(cycle)
                        m_before = orch.metrics.snapshot()
                        with _planned_stop("planned_takeover"):
                            orch.takeover_manual(
                                "soak_op", "计划内人工巡检接管演练", now_ms=now_ms
                            )
                        if not _try_recover_if_locked(
                            cycle,
                            now_ms + 200,
                            owned_lock_kind="planned_takeover",
                            expected_scene=SceneMode.MANUAL_OVERRIDE,
                            takeovers_before=m_before.manual_takeover_count,
                            estops_before=m_before.estop_count,
                            note="巡检结束交还自动状态机",
                        ):
                            _record_unexpected(
                                cycle, "人工接管恢复 confirm_recovery 失败或已被外部抢占"
                            )
                        action_busy_until_ms = now_ms + 200
                    elif cycle in estop_cycles:
                        if _supports_auto_estop_reset(resolved_ports["safety"]):
                            unavailable_cycle_ids.add(cycle)
                            m_before = orch.metrics.snapshot()
                            with _planned_stop("planned_estop"):
                                orch.trigger_estop(
                                    "计划内半程软急停演练",
                                    now_ms=now_ms,
                                    operator_id="soak_op",
                                )
                            _reset_safety_estop(resolved_ports["safety"])
                            if not _try_recover_if_locked(
                                cycle,
                                now_ms + 300,
                                owned_lock_kind="planned_estop",
                                expected_scene=SceneMode.ESTOP,
                                takeovers_before=m_before.manual_takeover_count,
                                estops_before=m_before.estop_count,
                                note="半程急停复位确认恢复",
                            ):
                                _record_unexpected(
                                    cycle, "半程急停复位恢复失败或已被外部抢占"
                                )
                            action_busy_until_ms = now_ms + 300
                        else:
                            # 真机急停仅允许现场人工旋钮释放，自动化循环不伪造自动复位
                            unsupported_fault_injections += 1
                            _execute_regular_workload(cycle, now_ms)
                    else:
                        _execute_regular_workload(cycle, now_ms)
                except _CoverageFailure:
                    raise
                except _PlannedStopFailure as exc:
                    _record_unexpected(cycle, str(exc))
                    run_status = "aborted"
                    pending_shutdown_prefix = f"周期 {cycle} {exc}"
                    break
                except KeyboardInterrupt:
                    raise
                except Exception as exc:
                    _record_unexpected(cycle, f"{type(exc).__name__}: {exc}")
                    _try_recover_if_locked(cycle, now_ms, owned_lock_kind=None)

                # 仅在周期业务完整收尾后记账 completed_cycles
                completed_cycles = cycle
                in_progress_cycle = None

                # 3) 定期多批离线日志去重补传、记录快照并原子落盘 checkpoint（纳入统一异常收尾）
                if cycle % snapshot_every_cycles == 0 or cycle == total_cycles:
                    _drain_audit(final=False)
                    if audit_cancelled.is_set():
                        pending_shutdown_prefix = f"周期 {cycle} 审计补传超时"
                        _record_unexpected(cycle, pending_shutdown_prefix)
                        run_status = "aborted"
                        break

                    snap, snap_ok, snap_err = _capture_runtime_snapshot_safe(
                        orch, last_trusted_snap
                    )
                    if not snap_ok:
                        _record_unexpected(
                            cycle, f"周期运行态快照异常: {snap_err}"
                        )
                        run_status = "aborted"
                        pending_shutdown_prefix = (
                            f"周期 {cycle} 运行态快照/审计状态不可读({snap_err})，触发安全停机"
                        )
                        break

                    last_trusted_snap = snap
                    mem_cur, _ = _read_mem_kib()
                    periodic_snapshots.append(
                        {
                            "elapsed_sec": round(cycle * cfg.step_interval_sec),
                            "scene": snap["scene"],
                            "worken_active_ms": _confirmed_worken(cycle * step_ms),
                            "unknown_duration_ms": snap["metrics"]["unknown_duration_ms"],
                            "sync_skew_p95_ms": snap["metrics"]["sync_skew_p95_ms"],
                            "fault_count": snap["metrics"]["fault_count"],
                            "estop_count": snap["metrics"]["estop_count"],
                            "manual_takeover_count": snap["metrics"][
                                "manual_takeover_count"
                            ],
                            "unexpected_failures": unexpected_failures,
                            "pending_audit_logs": snap["pending_audit_logs"],
                            "memory_current_kib": mem_cur,
                        }
                    )
                    if cfg.checkpoint_path is not None:
                        try:
                            _atomic_write_json(
                                cfg.checkpoint_path, _build_summary(snap).to_dict()
                            )
                        except OSError as exc:
                            checkpoint_write_error = exc
                            _record_unexpected(
                                cycle,
                                f"周期 checkpoint 落盘失败 {type(exc).__name__}: {exc}",
                            )
                            run_status = "aborted"
                            pending_shutdown_prefix = (
                                f"周期 {cycle} checkpoint 落盘失败({exc})，触发安全停机"
                            )
                            break

                if unexpected_failures > failures_before_cycle:
                    consecutive_failures += 1
                    if consecutive_failures >= cfg.max_consecutive_failures:
                        run_status = "aborted"
                        pending_shutdown_prefix = (
                            f"连续 {consecutive_failures} 个周期出现非预期失败，触发熔断停机"
                        )
                        break
                else:
                    consecutive_failures = 0

            if run_status == "running":
                # Wait out a partial interval without scheduling an extra safety poll.
                if cfg.realtime and trailing_ms:
                    _realtime_tick(mono_origin + duration_ms / 1000, tail=True)
                horizon_complete = True
        except _CoverageFailure as exc:
            run_status = "aborted"
            failed_cycle = in_progress_cycle or completed_cycles
            pending_shutdown_prefix = f"周期 {failed_cycle} {exc}"
            _record_unexpected(failed_cycle, str(exc))
        except KeyboardInterrupt:
            interrupted = True
            run_status = "interrupted"
            pending_shutdown_prefix = "收到 KeyboardInterrupt 人工中断信号"

        # 统一收尾阶段：
        # 1) 故障/中断先执行逐通道安全停机
        if run_status != "running":
            _run_emergency_shutdown(
                pending_shutdown_prefix or f"运行态异常中止({run_status})"
            )

        # 2) 终态补传与快照都可能被中断。隔离尚未结束的调用，保留未知余量并继续落盘。
        try:
            if not audit_cancelled.is_set():
                _drain_audit(final=True)
                if audit_cancelled.is_set():
                    _record_unexpected(completed_cycles, "终态审计补传超时")
                    if run_status == "running":
                        run_status = "aborted"
                        _run_emergency_shutdown("终态审计补传超时")
                    else:
                        abort_reason += "，终态审计补传超时"
            final_snap, snap_ok, snap_err = _capture_runtime_snapshot_safe(orch, last_trusted_snap)
        except KeyboardInterrupt:
            audit_cancelled.set()
            interrupted = True
            run_status = "interrupted"
            if not shutdown_receipt.attempted:
                _run_emergency_shutdown("终态审计期间收到 KeyboardInterrupt 中断信号")
            else:
                abort_reason += "，终态审计期间再次收到 KeyboardInterrupt 中断"
            final_snap, snap_ok, snap_err = _capture_runtime_snapshot_safe(orch, last_trusted_snap)

        if not snap_ok:
            _record_unexpected(completed_cycles, f"读取运行态快照异常: {snap_err}")
            if run_status == "running":
                run_status = "aborted"
                _run_emergency_shutdown(f"终态运行快照不可读({snap_err})")

        # 3) 若全流程正常完赛，清理本运行器下发的所有自有活跃导航任务（不干扰外部控制权）
        if run_status == "running" and owned_nav_task_ids:
            failed_ids, nav_errs = _cleanup_owned_nav_tasks(
                resolved_ports["nav"], owned_nav_task_ids
            )
            shutdown_receipt = ShutdownReceipt(
                attempted=True,
                all_stopped=not failed_ids,
                channels={"nav": "failed" if failed_ids else "stopped"},
                pending_nav_task_ids=list(failed_ids),
                errors=nav_errs,
            )
            if failed_ids:
                nav_cleanup_failures += len(failed_ids)
                _record_unexpected(
                    completed_cycles,
                    f"正常终态清理自有巡逻导航失败: {'; '.join(nav_errs)}",
                )

        # 4) 构建最终摘要并落盘 checkpoint（若磁盘拒写，保留旧文件并明确向外报错）
        # 即使最后一个周期已完成，周期快照仍为 running，只有结算后才发布终态。
        if run_status == "running":
            run_status = "completed"
        summary = _build_summary(final_snap)
        if cfg.checkpoint_path is not None:
            try:
                _atomic_write_json(cfg.checkpoint_path, summary.to_dict())
            except OSError as exc:
                raise OSError(
                    "checkpoint 落盘失败（已保留既有文件且清理临时文件）: "
                    f"{cfg.checkpoint_path}: {exc}"
                ) from exc
        if checkpoint_write_error is not None:
            raise OSError(
                f"压测周期 checkpoint 曾写入失败: {checkpoint_write_error}"
            ) from checkpoint_write_error
        return summary
    finally:
        if started_tracemalloc:
            tracemalloc.stop()


def evaluate_soak_acceptance(summary: SoakSummary) -> list[str]:
    """核验压测汇总是否满足自动化通过标准，返回未达标原因列表。"""
    violations: list[str] = []
    if summary.run_status != "completed":
        violations.append(f"run_status={summary.run_status} ({summary.abort_reason})")
    if summary.total_cycles <= 0 or summary.completed_cycles != summary.total_cycles:
        violations.append(f"completed_cycles={summary.completed_cycles}/{summary.total_cycles}")
    if summary.simulated_elapsed_sec != summary.planned_duration_sec:
        violations.append(f"duration_coverage={summary.simulated_elapsed_sec}/{summary.planned_duration_sec}")
    if summary.realtime and (
        not math.isfinite(summary.actual_monotonic_elapsed_sec)
        or summary.actual_monotonic_elapsed_sec < summary.planned_duration_sec
    ):
        violations.append(
            f"monotonic_coverage={summary.actual_monotonic_elapsed_sec}/{summary.planned_duration_sec}"
        )
    if summary.skipped_catchup_cycles:
        violations.append(f"skipped_catchup_cycles={summary.skipped_catchup_cycles}")
    if summary.monitored_cycles != summary.total_cycles:
        violations.append(f"monitored_cycles={summary.monitored_cycles}/{summary.total_cycles}")
    if summary.safety_polls_executed - summary.startup_safety_reads < summary.monitored_cycles:
        violations.append(f"safety_polls_executed={summary.safety_polls_executed}")
    if summary.total_executions != summary.expected_executions:
        violations.append(
            f"execution_coverage={summary.total_executions}/{summary.expected_executions}"
        )
    if summary.audit_write_rejections or not summary.audit_unique_writes:
        violations.append(f"audit_writes={summary.audit_unique_writes}; rejected={summary.audit_write_rejections}")
    if summary.missing_queue_calls:
        violations.append(f"missing_queue_calls={summary.missing_queue_calls}/{summary.expected_queue_calls}")
    if summary.planned_duration_sec >= 3600 and (
        summary.availability_ratio < 0.90 or not summary.expected_queue_calls
    ):
        violations.append("long soak requires availability >= 90% and a scheduled queue call")
    if summary.in_progress_cycle is not None:
        violations.append(f"in_progress_cycle={summary.in_progress_cycle}")
    if summary.final_control_owner == ControlOwner.HUMAN.value or summary.final_scene in (
        SceneMode.MANUAL_OVERRIDE.value,
        SceneMode.ESTOP.value,
        SceneMode.FAULT.value,
    ):
        violations.append(
            f"final_lock_state(owner={summary.final_control_owner}, scene={summary.final_scene})"
        )
    if summary.unexpected_failures > 0:
        violations.append(f"unexpected_failures={summary.unexpected_failures}")
    if summary.hall_audio_failures > 0:
        violations.append(f"hall_audio_failures={summary.hall_audio_failures}")
    if summary.queue_audio_failures > 0:
        violations.append(f"queue_audio_failures={summary.queue_audio_failures}")
    if summary.nav_cleanup_failures > 0:
        violations.append(f"nav_cleanup_failures={summary.nav_cleanup_failures}")
    if summary.shutdown_status.get("attempted") and not summary.shutdown_status.get(
        "all_stopped", False
    ):
        violations.append(
            f"shutdown_incomplete(channels={summary.shutdown_status.get('channels')})"
        )
    if summary.pending_audit_logs_end is None:
        violations.append("pending_audit_logs_end=unknown")
    elif summary.require_audit_drain and summary.pending_audit_logs_end > 0:
        violations.append(f"pending_audit_logs_end={summary.pending_audit_logs_end} > 0")
    if summary.unsupported_fault_injections:
        violations.append(f"unsupported_fault_injections={summary.unsupported_fault_injections}")
    if summary.confirmed_faults != summary.expected_faults:
        violations.append(f"confirmed_faults={summary.confirmed_faults}/{summary.expected_faults}")
    if summary.worken_active_ms <= 0:
        violations.append(f"worken_active_ms={summary.worken_active_ms}")
    if summary.unknown_duration_ms:
        violations.append(f"unknown_duration_ms={summary.unknown_duration_ms}")
    if summary.total_executions <= 0:
        violations.append("total_executions=0")
    if summary.execution_success_rate < 1.0:
        violations.append(
            f"execution_success_rate={summary.execution_success_rate} < 1.0"
        )
    if summary.sync_skew_p95_ms > 500.0:
        violations.append(f"sync_skew_p95_ms={summary.sync_skew_p95_ms} > 500.0")
    if summary.worken_active_ms > summary.simulated_elapsed_sec * 1000:
        violations.append("worken_active_ms exceeded simulated_elapsed_sec * 1000")
    return violations


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="tests.soak.soak_runner",
        description="武汉赛题3 · 8 小时内部连续运行压测脚本（对接 get_runtime_snapshot）",
    )
    parser.add_argument(
        "--site",
        default=str(SITE_1F_RAMP),
        help="声明式点位配置文件路径（默认一层门洞坡道路口点位）",
    )
    parser.add_argument(
        "--hours", type=float, default=8.0, help="压测时长（小时，默认 8.0）"
    )
    parser.add_argument(
        "--step-sec", type=float, default=10.0, help="单步周期（秒，默认 10.0）"
    )
    parser.add_argument(
        "--snapshot-sec",
        type=int,
        default=1800,
        help="快照与 checkpoint 落盘周期（秒，默认 1800）",
    )
    parser.add_argument(
        "--realtime",
        action="store_true",
        help="启用真实墙钟漂移补偿等待模式（默认关闭，使用虚拟时钟快速仿真验证）",
    )
    parser.add_argument("--no-faults", action="store_true", help="关闭计划内故障注入")
    parser.add_argument(
        "--no-interventions", action="store_true", help="关闭计划内人工介入演练"
    )
    parser.add_argument(
        "--offline-retain-only",
        action="store_true",
        help="纯离线留存模式（允许终态审计日志暂存本地并在报告中明示尚待同步，默认要求清账为 0）",
    )
    parser.add_argument(
        "--checkpoint",
        default="",
        help="可选：定期原子落盘检查点 JSON 路径（--realtime 指定 --output 时自动复用）",
    )
    parser.add_argument(
        "--output", default="", help="可选：将最终 JSON 压测报告原子写入指定路径"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    out_path = Path(args.output) if args.output else None
    checkpoint_path: Path | None = None
    if args.checkpoint:
        checkpoint_path = Path(args.checkpoint)
    elif args.realtime and out_path is not None:
        checkpoint_path = out_path

    cfg = SoakConfig(
        site_config_path=Path(args.site),
        duration_sec=max(60, int(args.hours * 3600)),
        step_interval_sec=max(5.0, float(args.step_sec)),
        snapshot_interval_sec=max(10, int(args.snapshot_sec)),
        realtime=bool(args.realtime),
        inject_planned_faults=not args.no_faults,
        inject_manual_interventions=not args.no_interventions,
        checkpoint_path=checkpoint_path,
        require_audit_drain=not args.offline_retain_only,
    )
    try:
        summary = run_soak_test(cfg)
        payload_dict = summary.to_dict()
        if out_path is not None:
            _atomic_write_json(out_path, payload_dict)
    except OSError as exc:
        print(f"压测报告或 checkpoint 落盘失败: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(payload_dict, ensure_ascii=False, indent=2))
    violations = evaluate_soak_acceptance(summary)
    return 0 if not violations else 2


if __name__ == "__main__":
    raise SystemExit(main())
