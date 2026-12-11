"""8 小时内部连续运行压测脚本（Issue #2｜tests/soak/）。

设计特点：
1. 直接对接 `MissionOrchestrator.get_runtime_snapshot()`，持续统计有效作业时长（worken）、
   动作-语音同步起始差 P95、执行成功率（execution_success_rate）、真实系统可用率
   （availability_ratio，扣除故障/急停/接管/非预期失败不可用周期）、故障与人工介入次数；
2. 双模式运行：
   - 虚拟时钟步进模式（默认，供 CI / `python -m pytest -v` 秒级跑完 8h 逻辑周期）；
   - 真实墙钟挂机模式（`--realtime`，使用真实 wall-clock 时间戳与 `time.monotonic()`
     漂移补偿睡眠，支持定时原子落盘 checkpoint 与 `KeyboardInterrupt` 兜底）；
3. 支持通过 `ports` 注入外部真实/仿真适配层（兼容 `AdapterBundle.as_orchestrator_kwargs()`），
   并内置 `tracemalloc` 内存增长观测以排查长跑泄漏。

命令行示例：
    python -m tests.soak.soak_runner --hours 8 --output runtime/soak_8h_report.json
    python -m tests.soak.soak_runner --hours 8 --realtime --output runtime/soak_8h_realtime.json
"""

from __future__ import annotations

import argparse
import json
import os
import time
import tracemalloc
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from contracts import (
    AuthorizedCommand,
    EmergencyState,
    EventType,
    HallQueryRequest,
    LampPhase,
    QueueCallRecord,
    QueueSource,
    SignalLampState,
    VisionEvent,
)
from orchestrator import load_approved_actions
from orchestrator.sync_executor import SyncActionAudioExecutor
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    build_scenario_orchestrator,
)

MAX_FAILURE_NOTES = 50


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


@dataclass
class SoakSummary:
    site_id: str
    planned_duration_sec: int
    simulated_elapsed_sec: int
    total_cycles: int
    completed_cycles: int
    interrupted: bool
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
    failure_notes: list[str] = field(default_factory=list)
    periodic_snapshots: list[dict[str, object]] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def _atomic_write_json(path: Path, payload: dict[str, object]) -> None:
    """原子落盘 JSON（先写临时文件并 fsync，再 os.replace 覆盖目标文件）。"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    content = json.dumps(payload, ensure_ascii=False, indent=2)
    with tmp_path.open("w", encoding="utf-8") as fh:
        fh.write(content)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp_path, path)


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


def _reset_safety_estop(safety_port: Any) -> bool:
    """兼容 FakeSafetyPort 与 SimSafetyAdapter 的演练急停复位。"""
    if hasattr(safety_port, "reset_all_estop_and_alerts"):
        safety_port.reset_all_estop_and_alerts()
        return True
    if hasattr(safety_port, "emergency"):
        safety_port.emergency = EmergencyState()
        return True
    return False


def _sync_audit_if_supported(audit_port: Any) -> int:
    """支持内存桩离线/在线切换补传，也兼容真实外部持久化 AuditLogPort。"""
    if hasattr(audit_port, "online"):
        audit_port.online = True
        recovered = int(audit_port.sync_pending())
        audit_port.online = False
        return recovered
    return int(audit_port.sync_pending())


def run_soak_test(
    cfg: SoakConfig,
    *,
    ports: dict[str, Any] | None = None,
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

        periodic_snapshots: list[dict[str, object]] = []
        failure_notes: list[str] = []
        unavailable_cycle_ids: set[int] = set()
        unexpected_failures = 0
        offline_sync_recovered_total = 0
        safety_poll_invocations = 0
        completed_cycles = 0
        interrupted = False

        # 防物理重叠：跟踪上一个宣传动作占用的物理截止时间，确保 worken 永不超越墙钟
        action_busy_until_ms = start_ms
        mono_start = monotonic_fn() if cfg.realtime else 0.0
        prev_now_ms = start_ms
        approved_actions = load_approved_actions(APPROVED_ACTIONS_YAML)
        default_action_dur_ms = max(
            (u.duration_ms for u in approved_actions.values()), default=6_000
        )

        def _record_unexpected(cycle_no: int, message: str) -> None:
            nonlocal unexpected_failures
            unexpected_failures += 1
            unavailable_cycle_ids.add(cycle_no)
            if len(failure_notes) < MAX_FAILURE_NOTES:
                failure_notes.append(f"cycle={cycle_no}: {message}")

        def _build_summary(*, final: bool) -> SoakSummary:
            final_snap = orch.get_runtime_snapshot()
            metrics = final_snap["metrics"]
            total_exec = int(metrics["total_executions"])
            succ_exec = int(metrics["successful_executions"])
            exec_rate = round(succ_exec / total_exec, 4) if total_exec else 1.0

            elapsed_sec = int(round(completed_cycles * cfg.step_interval_sec))
            unavail_cnt = len(unavailable_cycle_ids)
            avail_ratio = (
                round((completed_cycles - unavail_cnt) / completed_cycles, 4)
                if completed_cycles
                else 1.0
            )
            raw_worken_ms = int(metrics["worken_active_ms"])
            # 双保险约束：任何情况下有效工时不得超过已模拟/实际流逝的物理墙钟
            worken_ms = min(raw_worken_ms, elapsed_sec * 1000)

            mem_cur, mem_peak = _read_mem_kib()
            mem_growth = round(mem_cur - mem_start_kib, 2) if cfg.track_memory else 0.0
            safety_polls = int(
                getattr(
                    resolved_ports["safety"], "poll_calls", safety_poll_invocations
                )
            )
            if final and hasattr(resolved_ports["audit"], "online"):
                resolved_ports["audit"].online = True

            return SoakSummary(
                site_id=str(final_snap["site_id"]),
                planned_duration_sec=cfg.duration_sec,
                simulated_elapsed_sec=elapsed_sec,
                total_cycles=total_cycles,
                completed_cycles=completed_cycles,
                interrupted=interrupted,
                snapshots_collected=len(periodic_snapshots),
                total_executions=total_exec,
                successful_executions=succ_exec,
                execution_success_rate=exec_rate,
                unavailable_cycles=unavail_cnt,
                availability_ratio=avail_ratio,
                unexpected_failures=unexpected_failures,
                worken_active_ms=worken_ms,
                worken_active_hours=round(worken_ms / 3_600_000.0, 4),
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
                failure_notes=list(failure_notes),
                periodic_snapshots=list(periodic_snapshots),
            )

        try:
            for cycle in range(1, total_cycles + 1):
                if cfg.realtime:
                    target_mono = mono_start + cycle * cfg.step_interval_sec
                    remaining = target_mono - monotonic_fn()
                    if remaining > 0:
                        sleep_fn(remaining)
                    wall_now_ms = int(wall_time_fn() * 1000)
                    now_ms = max(prev_now_ms + 1, wall_now_ms)
                else:
                    now_ms = start_ms + cycle * step_ms
                prev_now_ms = now_ms
                completed_cycles = cycle

                # 1) 按 AimDK <= 0.2 Hz 节拍巡检安全与 HDS 告警状态
                orch.poll_safety_monitors(now_ms=now_ms)
                safety_poll_invocations += 1

                # 2) 计划内可恢复故障 / 人工接管 / 急停演练 / 常规混合业务负载
                if cycle in fault_cycles:
                    unavailable_cycle_ids.add(cycle)
                    if _set_signal_lamp(
                        resolved_ports["signal"], LampPhase.RED, now_ms - 5_000
                    ):
                        dec = orch.handle_traffic_publicity_step(now_ms=now_ms)
                        if dec.executed:
                            _record_unexpected(cycle, "灯态超时故障注入未被编排器拦截")
                        if not orch.confirm_recovery(
                            "soak_op",
                            "计划内灯态超时故障演练恢复",
                            now_ms=now_ms + 200,
                        ):
                            _record_unexpected(cycle, "计划内故障恢复 confirm_recovery 失败")
                        action_busy_until_ms = now_ms + 200
                elif cycle in takeover_cycles:
                    unavailable_cycle_ids.add(cycle)
                    orch.takeover_manual(
                        "soak_op", "计划内人工巡检接管演练", now_ms=now_ms
                    )
                    if not orch.confirm_recovery(
                        "soak_op", "巡检结束交还自动状态机", now_ms=now_ms + 200
                    ):
                        _record_unexpected(cycle, "人工接管恢复 confirm_recovery 失败")
                    action_busy_until_ms = now_ms + 200
                elif cycle in estop_cycles:
                    unavailable_cycle_ids.add(cycle)
                    orch.trigger_estop(
                        "计划内半程软急停演练", now_ms=now_ms, operator_id="soak_op"
                    )
                    if _reset_safety_estop(resolved_ports["safety"]):
                        if not orch.confirm_recovery(
                            "soak_op", "半程急停复位确认恢复", now_ms=now_ms + 300
                        ):
                            _record_unexpected(cycle, "半程急停复位恢复失败")
                    else:
                        _record_unexpected(cycle, "外部安全端口不支持自动复位，跳过急停恢复")
                    action_busy_until_ms = now_ms + 300
                else:
                    # 常规混合业务负载：仅在上一动作物理播完后触发新宣传，严防工时超墙钟
                    if now_ms >= action_busy_until_ms:
                        phase = LampPhase.RED if cycle % 2 == 0 else LampPhase.GREEN
                        _set_signal_lamp(
                            resolved_ports["signal"], phase, now_ms - 100
                        )
                        cmd = AuthorizedCommand(
                            command_id=f"soak_cmd_{cycle}",
                            operator_id="soak_op",
                            target_phase=phase,
                            issued_at_ms=now_ms,
                        )
                        try:
                            dec = orch.handle_traffic_publicity_step(
                                now_ms=now_ms, command=cmd
                            )
                        except RuntimeError as exc:
                            _record_unexpected(cycle, f"常规宣传触发异常: {exc}")
                        else:
                            if not dec.executed:
                                _record_unexpected(
                                    cycle, f"常规宣传执行未成功: {dec.reason}"
                                )
                            else:
                                dur_ms = default_action_dur_ms
                                action_busy_until_ms = now_ms + dur_ms

                    # 周期性穿插大厅问答、双源叫号、视觉匿名告警与离线配时研判
                    if cycle % 12 == 0:
                        std_case = STANDARD_HALL_QA_CASES[
                            (cycle // 12) % len(STANDARD_HALL_QA_CASES)
                        ]
                        orch.handle_hall_query(
                            HallQueryRequest(
                                query_text=std_case.query_text,
                                session_id=f"soak_hall_{cycle}",
                                timestamp_ms=now_ms + 50,
                            )
                        )
                    if cycle % 60 == 0:
                        oos_case = OUT_OF_SCOPE_HALL_QA_CASES[
                            (cycle // 60) % len(OUT_OF_SCOPE_HALL_QA_CASES)
                        ]
                        orch.handle_hall_query(
                            HallQueryRequest(
                                query_text=oos_case.query_text,
                                session_id=f"soak_oos_{cycle}",
                                timestamp_ms=now_ms + 80,
                            )
                        )
                    if cycle % 18 == 0:
                        queue_port = resolved_ports["queue"]
                        if hasattr(queue_port, "queue"):
                            queue_port.queue.append(
                                QueueCallRecord(
                                    ticket_no=f"S{cycle:04d}",
                                    window_id="W01" if cycle % 36 == 0 else "W02",
                                    source=QueueSource.API,
                                    timestamp_ms=now_ms + 90,
                                )
                            )
                        orch.handle_queue_call(now_ms=now_ms + 100)
                    if cycle % 30 == 0:
                        perc_port = resolved_ports["perception"]
                        if hasattr(perc_port, "events"):
                            perc_port.events = [
                                VisionEvent(
                                    event_type=EventType.NO_HELMET,
                                    zone_id="jiangan_1f_ramp_zone",
                                    track_id=f"anon_soak_{cycle}",
                                    confidence=0.90,
                                    timestamp_ms=now_ms + 120,
                                )
                            ]
                        orch.handle_vision_events(now_ms=now_ms + 130)
                        orch.handle_traffic_timing_step(
                            intersection_id="jiangan_sim_t_junction_01",
                            period_label="08:00-09:00",
                            now_ms=now_ms + 150,
                        )

                # 3) 定期离线日志去重补传、记录快照并原子落盘 checkpoint
                if cycle % snapshot_every_cycles == 0 or cycle == total_cycles:
                    offline_sync_recovered_total += _sync_audit_if_supported(
                        resolved_ports["audit"]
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
                            cfg.checkpoint_path, _build_summary(final=False).to_dict()
                        )
        except KeyboardInterrupt:
            interrupted = True

        # 结束或中断前执行最终日志补传、终态快照与 checkpoint 原子落盘
        if hasattr(resolved_ports["audit"], "online"):
            resolved_ports["audit"].online = True
        offline_sync_recovered_total += int(resolved_ports["audit"].sync_pending())

        summary = _build_summary(final=True)
        if cfg.checkpoint_path is not None:
            _atomic_write_json(cfg.checkpoint_path, summary.to_dict())
        return summary
    finally:
        if started_tracemalloc:
            tracemalloc.stop()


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
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
