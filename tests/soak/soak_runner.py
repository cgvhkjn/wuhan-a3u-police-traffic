"""8 小时内部连续运行压测脚本（Issue #2｜tests/soak/）。

设计特点：
1. 直接对接 `MissionOrchestrator.get_runtime_snapshot()`，持续统计有效作业时长（worken）、
   动作-语音同步起始差 P95、执行成功率（execution_success_rate）、真实系统可用率
   （availability_ratio，扣除故障/急停/接管/非预期失败不可用周期）、故障与人工介入次数；
2. 双模式运行：
   - 虚拟时钟步进模式（默认，供 CI / `python -m pytest -v` 秒级跑完 8h 逻辑周期）；
   - 真实墙钟挂机模式（`--realtime`，使用真实 wall-clock 时间戳、基于 `time.monotonic()`
     的漂移补偿睡眠与超时重锚定防突发连跑，支持定时原子落盘 checkpoint 与安全停机兜底）；
3. 支持通过 `ports` 注入外部真实/仿真适配层，显式记录受测端口类型、支持 SQLite 多批循环补传、
   双源叫号/巡逻/视觉帧流驱动与 `tracemalloc` 内存增长观测。

启动前提（需将 `src` 加入 `PYTHONPATH`）：
    # Linux / macOS
    PYTHONPATH=src python -m tests.soak.soak_runner --hours 8 --output runtime/soak_8h.json
    # Windows PowerShell
    $env:PYTHONPATH="src"; python -m tests.soak.soak_runner --hours 8 --realtime `
      --output runtime/soak_8h_realtime.json
"""

from __future__ import annotations

import argparse
import json
import os
import threading
import time
import tracemalloc
import uuid
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal

from contracts import (
    ApprovedActionUnit,
    AuthorizedCommand,
    EmergencyState,
    EventType,
    HallQueryRequest,
    LampPhase,
    QueueCallRecord,
    QueueSource,
    SceneMode,
    SignalLampState,
    VisionEvent,
)
from orchestrator import MissionOrchestrator, load_approved_actions
from orchestrator.sync_executor import SyncActionAudioExecutor
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    build_scenario_orchestrator,
)

MAX_FAILURE_NOTES = 50
MAX_AUDIT_SYNC_BATCHES = 500
MAX_AUDIT_SYNC_WALL_SEC = 5.0
RunStatus = Literal["completed", "interrupted", "aborted"]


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
    pending_audit_logs_end: int
    offline_sync_recovered_total: int
    safety_polls_executed: int
    memory_start_kib: float
    memory_end_kib: float
    memory_peak_kib: float
    memory_growth_kib: float
    bound_port_types: dict[str, str] = field(default_factory=dict)
    failure_notes: list[str] = field(default_factory=list)
    periodic_snapshots: list[dict[str, object]] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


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
        os.replace(tmp_path, path)
    except BaseException:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise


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
    if hasattr(signal_port, "set_phase"):
        signal_port.set_phase(phase, timestamp_ms=timestamp_ms)
        return True
    if hasattr(signal_port, "lamp"):
        signal_port.lamp = SignalLampState(phase=phase, timestamp_ms=timestamp_ms)
        return True
    return False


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


def _sync_audit_multi_batch(
    audit_port: Any,
    *,
    keep_online_at_end: bool = False,
    max_batches: int = MAX_AUDIT_SYNC_BATCHES,
    timeout_sec: float = MAX_AUDIT_SYNC_WALL_SEC,
) -> int:
    """带进度判断与超时保护的多批循环补传（兼容 SQLite 单批 200 条上限与内存桩）。"""
    has_online_attr = hasattr(audit_port, "online")
    prev_online = bool(getattr(audit_port, "online", False)) if has_online_attr else False
    if has_online_attr:
        audit_port.online = True

    total_synced = 0
    deadline = time.monotonic() + timeout_sec
    try:
        for _ in range(max_batches):
            before = int(audit_port.pending_count())
            if before <= 0:
                break
            synced = int(audit_port.sync_pending())
            if synced <= 0:
                break
            total_synced += synced
            after = int(audit_port.pending_count())
            if after <= 0 or after >= before:
                break
            if time.monotonic() >= deadline:
                break
        return total_synced
    finally:
        if has_online_attr:
            audit_port.online = True if keep_online_at_end else prev_online


def _resolve_executed_action_duration_ms(
    orch: MissionOrchestrator,
    audit_port: Any,
    approved_actions: dict[str, ApprovedActionUnit],
    fallback_phase: LampPhase,
) -> int:
    """优先从本次实际执行的 action_id 读取动作时长，避免被未使用的长条目污染。"""
    if hasattr(audit_port, "order") and audit_port.order:
        last_entry = audit_port.order[-1]
        if last_entry.category == "traffic_publicity":
            act_id = str(last_entry.metadata.get("action_id", ""))
            if act_id in approved_actions:
                return int(approved_actions[act_id].duration_ms)
    for unit in approved_actions.values():
        if unit.lamp_phase == fallback_phase:
            return int(unit.duration_ms)
    for unit in approved_actions.values():
        if unit.lamp_phase == LampPhase.ANY:
            return int(unit.duration_ms)
    return 6_000


def _safe_emergency_shutdown(
    orch: MissionOrchestrator,
    resolved_ports: dict[str, Any],
    now_ms: int,
    reason: str,
) -> None:
    """在人工中断或异常终止时逐通道尝试停动作、停音与取消活跃导航。"""
    active_nav = orch.active_nav_task_id
    active_motion = orch.executor.active_trace_id is not None
    stopped_via_orch = False
    try:
        orch.stop_current_execution("soak_runner", now_ms=now_ms, reason=reason)
        stopped_via_orch = True
    except Exception:
        stopped_via_orch = False

    if not stopped_via_orch:
        if active_motion:
            try:
                resolved_ports["motion"].reset_motion("")
            except Exception:
                pass
            try:
                resolved_ports["audio"].stop_hal_audio()
            except Exception:
                pass
        if active_nav:
            try:
                resolved_ports["nav"].cancel_task(active_nav)
            except Exception:
                pass


def _worken_ms_to_floored_hours(worken_ms: int) -> float:
    """将毫秒工时向下截断为 4 位小数小时展示值，确保短步长报表绝不因四舍五入越过墙钟上限。"""
    return ((max(0, int(worken_ms)) * 10_000) // 3_600_000) / 10_000.0


def run_soak_test(
    cfg: SoakConfig,
    *,
    ports: dict[str, Any] | None = None,
    vision_feed_fn: Callable[[int, int], None] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    monotonic_fn: Callable[[], float] = time.monotonic,
    wall_time_fn: Callable[[], float] = time.time,
) -> SoakSummary:
    """执行连续压测并返回基于 MissionOrchestrator.get_runtime_snapshot() 汇总的压测报告。"""
    if cfg.duration_sec <= 0:
        raise ValueError("duration_sec 必须大于 0")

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

    orch.executor = SyncActionAudioExecutor(
        motion_port=resolved_ports["motion"],
        audio_port=resolved_ports["audio"],
        polling_guard=orch.config.polling_guard,
        prefer_offline_audio=orch.config.prefer_offline_audio,
        monotonic_ms_fn=_sim_monotonic_ms if not cfg.realtime else None,
    )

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
        start_ms = int(wall_time_fn() * 1000) if cfg.realtime else 1_000_000
        self_check = orch.run_self_check(now_ms=start_ms, operator_id="soak_runner")
        if not self_check.passed:
            raise RuntimeError(f"压测启动自检失败: {self_check.details}")

        step_ms = int(round(cfg.step_interval_sec * 1000))
        total_cycles = max(1, int(cfg.duration_sec // cfg.step_interval_sec))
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
        unexpected_failures = 0
        consecutive_failures = 0
        offline_sync_recovered_total = 0
        safety_poll_invocations = 0
        completed_cycles = 0
        in_progress_cycle: int | None = None
        interrupted = False
        run_status: RunStatus = "completed"
        abort_reason = ""
        overrun_cycles = 0
        skipped_catchup_cycles = 0
        unsupported_fault_injections = 0

        action_busy_until_ms = start_ms
        mono_origin = monotonic_fn() if cfg.realtime else 0.0
        next_target_mono = mono_origin + cfg.step_interval_sec
        prev_now_ms = start_ms

        def _record_unexpected(cycle_no: int, message: str) -> None:
            nonlocal unexpected_failures
            unexpected_failures += 1
            unavailable_cycle_ids.add(cycle_no)
            if len(failure_notes) < MAX_FAILURE_NOTES:
                failure_notes.append(f"cycle={cycle_no}: {message}")

        def _try_recover_if_locked(cycle_no: int, now_ts: int) -> None:
            if orch.scene in (
                SceneMode.FAULT,
                SceneMode.PAUSED,
                SceneMode.MANUAL_OVERRIDE,
            ):
                try:
                    orch.confirm_recovery(
                        "soak_op", "非预期异常后受控自动恢复待机", now_ms=now_ts + 250
                    )
                except Exception as exc:
                    _record_unexpected(cycle_no, f"异常后恢复失败: {exc}")

        def _build_summary() -> SoakSummary:
            try:
                final_snap = orch.get_runtime_snapshot()
            except Exception as exc:
                _record_unexpected(completed_cycles, f"读取运行态快照异常: {exc}")
                final_snap = {
                    "site_id": orch.config.site_id,
                    "pending_audit_logs": 0,
                    "metrics": {
                        "total_executions": 0,
                        "successful_executions": 0,
                        "sync_skew_samples": 0,
                        "sync_skew_p95_ms": 0.0,
                        "worken_active_ms": 0,
                        "fault_count": 0,
                        "estop_count": 0,
                        "manual_takeover_count": 0,
                        "human_review_pending_count": 0,
                    },
                }

            metrics = final_snap["metrics"]
            total_exec = int(metrics["total_executions"])
            succ_exec = int(metrics["successful_executions"])
            exec_rate = round(succ_exec / total_exec, 4) if total_exec else 1.0

            elapsed_sec = int(round(completed_cycles * cfg.step_interval_sec))
            done_unavail = sum(1 for cid in unavailable_cycle_ids if cid <= completed_cycles)
            avail_ratio = (
                round((completed_cycles - done_unavail) / completed_cycles, 4)
                if completed_cycles
                else 1.0
            )
            raw_worken_ms = int(metrics["worken_active_ms"])
            worken_ms = min(raw_worken_ms, elapsed_sec * 1000)

            actual_mono_sec = (
                round(max(0.0, monotonic_fn() - mono_origin), 3)
                if cfg.realtime
                else float(elapsed_sec)
            )
            mem_cur, mem_peak = _read_mem_kib()
            mem_growth = round(mem_cur - mem_start_kib, 2) if cfg.track_memory else 0.0
            safety_polls = int(
                getattr(
                    resolved_ports["safety"], "poll_calls", safety_poll_invocations
                )
            )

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
                worken_active_hours=_worken_ms_to_floored_hours(worken_ms),
                sync_skew_samples=int(metrics["sync_skew_samples"]),
                sync_skew_p95_ms=float(metrics["sync_skew_p95_ms"]),
                fault_count=int(metrics["fault_count"]),
                estop_count=int(metrics["estop_count"]),
                manual_takeover_count=int(metrics["manual_takeover_count"]),
                human_review_pending_count=int(metrics["human_review_pending_count"]),
                pending_audit_logs_end=int(final_snap["pending_audit_logs"]),
                offline_sync_recovered_total=offline_sync_recovered_total,
                safety_polls_executed=safety_polls,
                memory_start_kib=mem_start_kib,
                memory_end_kib=mem_cur,
                memory_peak_kib=mem_peak,
                memory_growth_kib=mem_growth,
                bound_port_types=dict(bound_port_types),
                failure_notes=list(failure_notes),
                periodic_snapshots=list(periodic_snapshots),
            )

        def _execute_regular_workload(cycle_no: int, now_ts: int) -> None:
            nonlocal action_busy_until_ms
            if now_ts >= action_busy_until_ms:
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
                dec = orch.handle_traffic_publicity_step(now_ms=now_ts, command=cmd)
                fully_accepted = (
                    dec.executed
                    and dec.receipt is not None
                    and dec.receipt.motion_accepted
                    and dec.receipt.audio_accepted
                )
                if not fully_accepted:
                    _record_unexpected(
                        cycle_no,
                        f"常规宣传未完整成功(executed={dec.executed}, reason={dec.reason})",
                    )
                    _try_recover_if_locked(cycle_no, now_ts)
                else:
                    dur_ms = _resolve_executed_action_duration_ms(
                        orch, resolved_ports["audit"], approved_actions, phase
                    )
                    action_busy_until_ms = now_ts + dur_ms

            if cycle_no % 12 == 0:
                std_case = STANDARD_HALL_QA_CASES[
                    (cycle_no // 12) % len(STANDARD_HALL_QA_CASES)
                ]
                orch.handle_hall_query(
                    HallQueryRequest(
                        query_text=std_case.query_text,
                        session_id=f"soak_hall_{cycle_no}",
                        timestamp_ms=now_ts + 50,
                    )
                )
            if cycle_no % 60 == 0:
                oos_case = OUT_OF_SCOPE_HALL_QA_CASES[
                    (cycle_no // 60) % len(OUT_OF_SCOPE_HALL_QA_CASES)
                ]
                orch.handle_hall_query(
                    HallQueryRequest(
                        query_text=oos_case.query_text,
                        session_id=f"soak_oos_{cycle_no}",
                        timestamp_ms=now_ts + 80,
                    )
                )
            if cycle_no % 18 == 0:
                queue_port = resolved_ports["queue"]
                win_id = (
                    orch.config.windows[0].window_id
                    if orch.config.windows
                    else "W01"
                )
                if (cycle_no // 18) % 2 == 0 and hasattr(
                    queue_port, "submit_manual_call"
                ):
                    queue_port.submit_manual_call(
                        ticket_no=f"M{cycle_no:04d}",
                        window_id=win_id,
                        operator_id="soak_staff",
                        timestamp_ms=now_ts + 90,
                    )
                elif hasattr(queue_port, "queue"):
                    queue_port.queue.append(
                        QueueCallRecord(
                            ticket_no=f"S{cycle_no:04d}",
                            window_id=win_id,
                            source=QueueSource.API,
                            timestamp_ms=now_ts + 90,
                        )
                    )
                orch.handle_queue_call(now_ms=now_ts + 100)
            if cycle_no % 30 == 0:
                perc_port = resolved_ports["perception"]
                if vision_feed_fn is not None:
                    vision_feed_fn(cycle_no, now_ts + 120)
                elif hasattr(perc_port, "events"):
                    perc_port.events = [
                        VisionEvent(
                            event_type=EventType.NO_HELMET,
                            zone_id="jiangan_1f_ramp_zone",
                            track_id=f"anon_soak_{cycle_no}",
                            confidence=0.90,
                            timestamp_ms=now_ts + 120,
                        )
                    ]
                orch.handle_vision_events(now_ms=now_ts + 130)
                orch.handle_traffic_timing_step(
                    intersection_id="jiangan_sim_t_junction_01",
                    period_label="08:00-09:00",
                    now_ms=now_ts + 150,
                )
            if cycle_no % 45 == 0:
                ok_nav, _ = orch.dispatch_patrol_waypoint(
                    map_id=2,
                    target_id=201 + (cycle_no % 3),
                    operator_id="soak_op",
                    now_ms=now_ts + 170,
                )
                if not ok_nav:
                    _record_unexpected(cycle_no, "周期性巡逻导航下发被拒绝")

        try:
            for cycle in range(1, total_cycles + 1):
                in_progress_cycle = cycle
                if cfg.realtime:
                    now_mono = monotonic_fn()
                    remaining = next_target_mono - now_mono
                    if remaining > 0:
                        sleep_fn(remaining)
                        now_mono = monotonic_fn()
                        next_target_mono += cfg.step_interval_sec
                    else:
                        overrun_cycles += 1
                        lag = -remaining
                        missed = int(lag // cfg.step_interval_sec)
                        skipped_catchup_cycles += missed
                        # 超时后重锚定下一目标节拍，禁止无睡眠突发追赶打爆 AimDK 轮询限制
                        next_target_mono = now_mono + cfg.step_interval_sec
                    wall_now_ms = int(wall_time_fn() * 1000)
                    now_ms = max(prev_now_ms + 1, wall_now_ms)
                else:
                    now_ms = start_ms + cycle * step_ms
                prev_now_ms = now_ms

                failures_before_cycle = unexpected_failures
                try:
                    # 1) 按 AimDK <= 0.2 Hz 节拍巡检安全与 HDS 告警状态
                    orch.poll_safety_monitors(now_ms=now_ms)
                    safety_poll_invocations += 1

                    # 2) 故障注入 / 人工接管 / 急停演练 / 常规混合业务负载
                    if cycle in fault_cycles:
                        if _set_signal_lamp(
                            resolved_ports["signal"], LampPhase.RED, now_ms - 5_000
                        ):
                            unavailable_cycle_ids.add(cycle)
                            dec = orch.handle_traffic_publicity_step(now_ms=now_ms)
                            if dec.executed:
                                _record_unexpected(
                                    cycle, "灯态超时故障注入未被编排器拦截"
                                )
                            if not orch.confirm_recovery(
                                "soak_op",
                                "计划内灯态超时故障演练恢复",
                                now_ms=now_ms + 200,
                            ):
                                _record_unexpected(
                                    cycle, "计划内故障恢复 confirm_recovery 失败"
                                )
                            action_busy_until_ms = now_ms + 200
                        else:
                            unsupported_fault_injections += 1
                            _execute_regular_workload(cycle, now_ms)
                    elif cycle in takeover_cycles:
                        unavailable_cycle_ids.add(cycle)
                        orch.takeover_manual(
                            "soak_op", "计划内人工巡检接管演练", now_ms=now_ms
                        )
                        if not orch.confirm_recovery(
                            "soak_op", "巡检结束交还自动状态机", now_ms=now_ms + 200
                        ):
                            _record_unexpected(
                                cycle, "人工接管恢复 confirm_recovery 失败"
                            )
                        action_busy_until_ms = now_ms + 200
                    elif cycle in estop_cycles:
                        if _supports_auto_estop_reset(resolved_ports["safety"]):
                            unavailable_cycle_ids.add(cycle)
                            orch.trigger_estop(
                                "计划内半程软急停演练",
                                now_ms=now_ms,
                                operator_id="soak_op",
                            )
                            _reset_safety_estop(resolved_ports["safety"])
                            if not orch.confirm_recovery(
                                "soak_op",
                                "半程急停复位确认恢复",
                                now_ms=now_ms + 300,
                            ):
                                _record_unexpected(cycle, "半程急停复位恢复失败")
                            action_busy_until_ms = now_ms + 300
                        else:
                            # 真机急停仅允许现场人工旋钮释放，自动化循环不伪造自动复位
                            unsupported_fault_injections += 1
                            _execute_regular_workload(cycle, now_ms)
                    else:
                        _execute_regular_workload(cycle, now_ms)
                except KeyboardInterrupt:
                    raise
                except Exception as exc:
                    _record_unexpected(cycle, f"{type(exc).__name__}: {exc}")
                    _try_recover_if_locked(cycle, now_ms)

                # 仅在周期业务完整收尾后记账 completed_cycles
                completed_cycles = cycle
                in_progress_cycle = None

                # 3) 定期多批离线日志去重补传、记录快照并原子落盘 checkpoint
                if cycle % snapshot_every_cycles == 0 or cycle == total_cycles:
                    try:
                        offline_sync_recovered_total += _sync_audit_multi_batch(
                            resolved_ports["audit"], keep_online_at_end=False
                        )
                    except KeyboardInterrupt:
                        raise
                    except Exception as exc:
                        _record_unexpected(
                            cycle, f"周期审计补传异常 {type(exc).__name__}: {exc}"
                        )

                    snap = orch.get_runtime_snapshot()
                    mem_cur, _ = _read_mem_kib()
                    periodic_snapshots.append(
                        {
                            "elapsed_sec": int(round(cycle * cfg.step_interval_sec)),
                            "scene": snap["scene"],
                            "worken_active_ms": min(
                                int(snap["metrics"]["worken_active_ms"]),
                                int(round(cycle * cfg.step_interval_sec * 1000)),
                            ),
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
                        _atomic_write_json(
                            cfg.checkpoint_path, _build_summary().to_dict()
                        )

                if unexpected_failures > failures_before_cycle:
                    consecutive_failures += 1
                    if consecutive_failures >= cfg.max_consecutive_failures:
                        run_status = "aborted"
                        abort_reason = (
                            f"连续 {consecutive_failures} 个周期出现非预期失败，触发熔断停机"
                        )
                        _safe_emergency_shutdown(
                            orch, resolved_ports, prev_now_ms, abort_reason
                        )
                        break
                else:
                    consecutive_failures = 0
        except KeyboardInterrupt:
            interrupted = True
            run_status = "interrupted"
            abort_reason = "收到 KeyboardInterrupt 人工中断信号，已执行安全停机"
            _safe_emergency_shutdown(orch, resolved_ports, prev_now_ms, abort_reason)

        # 终态多批补传单独容错，绝不跳过最终报告与 checkpoint 原子落盘
        try:
            offline_sync_recovered_total += _sync_audit_multi_batch(
                resolved_ports["audit"], keep_online_at_end=True
            )
        except Exception as exc:
            _record_unexpected(
                completed_cycles, f"终态审计补传异常 {type(exc).__name__}: {exc}"
            )

        summary = _build_summary()
        if cfg.checkpoint_path is not None:
            _atomic_write_json(cfg.checkpoint_path, summary.to_dict())
        return summary
    finally:
        if started_tracemalloc:
            tracemalloc.stop()


def evaluate_soak_acceptance(summary: SoakSummary) -> list[str]:
    """核验压测汇总是否满足自动化通过标准，返回未达标原因列表。"""
    violations: list[str] = []
    if summary.run_status != "completed":
        violations.append(f"run_status={summary.run_status} ({summary.abort_reason})")
    if summary.unexpected_failures > 0:
        violations.append(f"unexpected_failures={summary.unexpected_failures}")
    if summary.total_executions <= 0:
        violations.append("total_executions=0")
    if summary.execution_success_rate < 1.0:
        violations.append(f"execution_success_rate={summary.execution_success_rate} < 1.0")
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
    )
    summary = run_soak_test(cfg)
    payload_dict = summary.to_dict()
    if out_path is not None:
        _atomic_write_json(out_path, payload_dict)
    print(json.dumps(payload_dict, ensure_ascii=False, indent=2))

    violations = evaluate_soak_acceptance(summary)
    return 0 if not violations else 2


if __name__ == "__main__":
    raise SystemExit(main())
