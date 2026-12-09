"""8 小时内部连续运行压测脚本（Issue #2｜tests/soak/）。

设计特点：
1. 直接对接 `MissionOrchestrator.get_runtime_snapshot()`，持续统计有效作业时长（worken）、
   动作-语音同步起始差 P95、技术可用率、故障次数与人工介入次数；
2. 双模式运行：
   - 虚拟时钟步进模式（默认，供 CI / `python -m pytest -v` 秒级跑完 8 小时 28,800s 完整逻辑周期）；
   - 真实墙钟挂机模式（`--realtime`，供实验室/真机连续 8 小时浸泡压测并定时落盘报告）。

命令行示例：
    python -m tests.soak.soak_runner --hours 8 --output runtime/soak_8h_report.json
    python -m tests.soak.soak_runner --hours 8 --realtime --output runtime/soak_8h_realtime.json
"""

from __future__ import annotations

import argparse
import json
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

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
from orchestrator.sync_executor import SyncActionAudioExecutor
from tests.scenarios.conftest import SITE_1F_RAMP, build_scenario_orchestrator
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES


@dataclass(frozen=True)
class SoakConfig:
    site_config_path: Path = SITE_1F_RAMP
    duration_sec: int = 8 * 3600  # 28,800s = 8 小时
    step_interval_sec: float = 10.0  # 每 10s 一个业务与安全巡检步（严格 <= 0.2Hz 安全轮询红线）
    snapshot_interval_sec: int = 1800  # 每 30 分钟采集一次 get_runtime_snapshot()
    realtime: bool = False
    inject_planned_faults: bool = True
    inject_manual_interventions: bool = True


@dataclass
class SoakSummary:
    site_id: str
    planned_duration_sec: int
    simulated_elapsed_sec: int
    total_cycles: int
    snapshots_collected: int
    total_executions: int
    successful_executions: int
    availability_ratio: float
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
    periodic_snapshots: list[dict[str, object]] = field(default_factory=list)

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def run_soak_test(cfg: SoakConfig) -> SoakSummary:
    """执行连续压测并返回基于 MissionOrchestrator.get_runtime_snapshot() 汇总的压测报告。"""
    orch, ports = build_scenario_orchestrator(cfg.site_config_path, online_audit=False)

    # 注入可控抖动时钟（模拟 25ms~220ms 局域网 RPC 同步起始差，校验 P95 <= 500ms）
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
        motion_port=ports["motion"],
        audio_port=ports["audio"],
        polling_guard=orch.config.polling_guard,
        prefer_offline_audio=orch.config.prefer_offline_audio,
        monotonic_ms_fn=_sim_monotonic_ms if not cfg.realtime else None,
    )

    start_ms = 1_000_000
    self_check = orch.run_self_check(now_ms=start_ms, operator_id="soak_runner")
    if not self_check.passed:
        raise RuntimeError(f"压测启动自检失败: {self_check.details}")

    step_ms = int(cfg.step_interval_sec * 1000)
    total_cycles = max(1, int(cfg.duration_sec // cfg.step_interval_sec))
    snapshot_every_cycles = max(1, int(cfg.snapshot_interval_sec // cfg.step_interval_sec))

    # 计划内可控故障与人工介入节点（用于检验压测统计器能精确捕获故障、急停与人工接管）
    fault_cycles = {total_cycles // 3, (2 * total_cycles) // 3} if cfg.inject_planned_faults else set()
    takeover_cycles = (
        {total_cycles // 4, (3 * total_cycles) // 4} if cfg.inject_manual_interventions else set()
    )
    estop_cycles = {total_cycles // 2} if cfg.inject_manual_interventions else set()

    periodic_snapshots: list[dict[str, object]] = []
    offline_sync_recovered_total = 0

    for cycle in range(1, total_cycles + 1):
        now_ms = start_ms + cycle * step_ms
        if cfg.realtime:
            time.sleep(cfg.step_interval_sec)

        # 1) 按 AimDK <= 0.2 Hz 节拍巡检安全与 HDS 告警状态
        orch.poll_safety_monitors(now_ms=now_ms)

        # 2) 计划内可恢复故障 / 人工接管 / 急停演练 / 常规混合业务负载
        if cycle in fault_cycles:
            ports["signal"].lamp = SignalLampState(phase=LampPhase.RED, timestamp_ms=now_ms - 5_000)
            dec = orch.handle_traffic_publicity_step(now_ms=now_ms)
            assert dec.executed is False
            assert orch.confirm_recovery("soak_op", "计划内灯态超时故障演练恢复", now_ms=now_ms + 200)
        elif cycle in takeover_cycles:
            orch.takeover_manual("soak_op", "计划内人工巡检接管演练", now_ms=now_ms)
            assert orch.confirm_recovery("soak_op", "巡检结束交还自动状态机", now_ms=now_ms + 200)
        elif cycle in estop_cycles:
            orch.trigger_estop("计划内半程软急停演练", now_ms=now_ms, operator_id="soak_op")
            ports["safety"].emergency = EmergencyState()
            assert orch.confirm_recovery("soak_op", "半程急停复位确认恢复", now_ms=now_ms + 300)
        else:
            # 常规混合业务负载：标准动作与离线语音同步（每周期累计 worken 有效作业时长）
            phase = LampPhase.RED if cycle % 2 == 0 else LampPhase.GREEN
            ports["signal"].lamp = SignalLampState(phase=phase, timestamp_ms=now_ms - 100)
            cmd = AuthorizedCommand(
                command_id=f"soak_cmd_{cycle}",
                operator_id="soak_op",
                target_phase=phase,
                issued_at_ms=now_ms,
            )
            dec = orch.handle_traffic_publicity_step(now_ms=now_ms, command=cmd)
            assert dec.executed is True

            # 周期性穿插大厅问答、双源叫号、视觉匿名告警与离线配时研判
            if cycle % 12 == 0:
                std_case = STANDARD_HALL_QA_CASES[(cycle // 12) % len(STANDARD_HALL_QA_CASES)]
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
                ports["queue"].queue.append(
                    QueueCallRecord(
                        ticket_no=f"S{cycle:04d}",
                        window_id="W01" if cycle % 36 == 0 else "W02",
                        source=QueueSource.API,
                        timestamp_ms=now_ms + 90,
                    )
                )
                orch.handle_queue_call(now_ms=now_ms + 100)
            if cycle % 30 == 0:
                ev = VisionEvent(
                    event_type=EventType.NO_HELMET,
                    zone_id="jiangan_1f_ramp_zone",
                    track_id=f"anon_soak_{cycle}",
                    confidence=0.90,
                    timestamp_ms=now_ms + 120,
                )
                ports["perception"].events = [ev]
                orch.handle_vision_events(now_ms=now_ms + 130)
                orch.handle_traffic_timing_step(
                    intersection_id="jiangan_sim_t_junction_01",
                    period_label="08:00-09:00",
                    now_ms=now_ms + 150,
                )

        # 5) 定期模拟局域网短暂恢复，完成断网日志去重补传并记录运行态快照
        if cycle % snapshot_every_cycles == 0 or cycle == total_cycles:
            ports["audit"].online = True
            offline_sync_recovered_total += ports["audit"].sync_pending()
            ports["audit"].online = False
            snap = orch.get_runtime_snapshot()
            periodic_snapshots.append(
                {
                    "elapsed_sec": int(cycle * cfg.step_interval_sec),
                    "scene": snap["scene"],
                    "worken_active_ms": snap["metrics"]["worken_active_ms"],
                    "sync_skew_p95_ms": snap["metrics"]["sync_skew_p95_ms"],
                    "fault_count": snap["metrics"]["fault_count"],
                    "estop_count": snap["metrics"]["estop_count"],
                    "manual_takeover_count": snap["metrics"]["manual_takeover_count"],
                    "pending_audit_logs": snap["pending_audit_logs"],
                }
            )

    # 结束前做一次最终复连补传并读取终态快照
    ports["audit"].online = True
    offline_sync_recovered_total += ports["audit"].sync_pending()
    final_snap = orch.get_runtime_snapshot()
    m = final_snap["metrics"]
    total_exec = int(m["total_executions"])
    succ_exec = int(m["successful_executions"])
    availability = round(succ_exec / total_exec, 4) if total_exec else 1.0
    worken_ms = int(m["worken_active_ms"])

    return SoakSummary(
        site_id=str(final_snap["site_id"]),
        planned_duration_sec=cfg.duration_sec,
        simulated_elapsed_sec=int(total_cycles * cfg.step_interval_sec),
        total_cycles=total_cycles,
        snapshots_collected=len(periodic_snapshots),
        total_executions=total_exec,
        successful_executions=succ_exec,
        availability_ratio=availability,
        worken_active_ms=worken_ms,
        worken_active_hours=round(worken_ms / 3_600_000.0, 4),
        sync_skew_samples=int(m["sync_skew_samples"]),
        sync_skew_p95_ms=float(m["sync_skew_p95_ms"]),
        fault_count=int(m["fault_count"]),
        estop_count=int(m["estop_count"]),
        manual_takeover_count=int(m["manual_takeover_count"]),
        human_review_pending_count=int(m["human_review_pending_count"]),
        pending_audit_logs_end=int(final_snap["pending_audit_logs"]),
        offline_sync_recovered_total=offline_sync_recovered_total,
        safety_polls_executed=int(ports["safety"].poll_calls),
        periodic_snapshots=periodic_snapshots,
    )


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
    parser.add_argument("--hours", type=float, default=8.0, help="压测时长（小时，默认 8.0）")
    parser.add_argument("--step-sec", type=float, default=10.0, help="单步周期（秒，默认 10.0）")
    parser.add_argument(
        "--realtime",
        action="store_true",
        help="启用真实墙钟等待模式（默认关闭，使用虚拟时钟快速仿真验证）",
    )
    parser.add_argument("--no-faults", action="store_true", help="关闭计划内故障注入")
    parser.add_argument("--no-interventions", action="store_true", help="关闭计划内人工介入演练")
    parser.add_argument("--output", default="", help="可选：将 JSON 压测报告写入指定路径")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    cfg = SoakConfig(
        site_config_path=Path(args.site),
        duration_sec=max(60, int(args.hours * 3600)),
        step_interval_sec=max(5.0, float(args.step_sec)),
        realtime=bool(args.realtime),
        inject_planned_faults=not args.no_faults,
        inject_manual_interventions=not args.no_interventions,
    )
    summary = run_soak_test(cfg)
    payload = json.dumps(summary.to_dict(), ensure_ascii=False, indent=2)
    if args.output:
        out_path = Path(args.output)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(payload, encoding="utf-8")
    print(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
