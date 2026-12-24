"""8 小时连续运行压测自动化回归测试（Issue #2｜tests/soak/）。

覆盖验证项：
1. 8 小时混合业务虚拟时钟压测、`availability_ratio` 与 `execution_success_rate` 区分；
2. `--step-sec 5` 与极短步长下 `worken_active_ms` / `worken_active_hours` 不超物理墙钟；
3. `--realtime` 漂移补偿、阻塞超时重锚定（防突发追赶）、checkpoint 原子落盘与中断安全停机；
4. 端口抛错受控计入 `unexpected_failures`、连续故障熔断停机、部分接受（PARTIAL）判定非零退出；
5. 只读信号源不误记不可用周期、单批受限审计存储（模拟 SQLite 200 条上限）多批循环清空；
6. 直连吴鑫 PR #6 `AdapterBundle` + 尹文卓 PR #7 `PerceptionService` / `OfflineTimingAdvisor` 联调。
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest

from adapters import build_adapters_from_site_config
from contracts import (
    AuditLogEntry,
    ControlOwner,
    LampPhase,
    NavTaskState,
    SceneMode,
    SignalLampState,
)
from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config
from orchestrator.state_machine import ArbitrationDecision
from perception import Detection, Frame
from tests.fakes.in_memory_ports import (
    FakeAudioPort,
    FakeAuditLogPort,
    FakeMotionPort,
    FakeNavPort,
    FakeSafetyPort,
    FakeSignalSourcePort,
)
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    SITE_8F_HALL,
    ReplayClock,
    ScenarioHallKnowledgePort,
    build_peak_replay_ports,
)
from tests.soak.soak_runner import (
    SoakConfig,
    _build_injection_schedule,
    evaluate_soak_acceptance,
    run_soak_test,
)
from tests.soak.soak_runner import main as soak_cli_main


def test_8h_continuous_soak_mixed_workload_and_snapshot_metrics():
    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=8 * 3600,
            step_interval_sec=10.0,
            snapshot_interval_sec=1800,
            realtime=False,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        )
    )

    assert summary.site_id == "wuhan_jiangan_1f_ramp_junction_sim"
    assert summary.run_status == "completed"
    assert summary.simulated_elapsed_sec == 28_800
    assert summary.completed_cycles == summary.total_cycles == 2_880
    assert summary.in_progress_cycle is None
    assert summary.interrupted is False
    assert summary.snapshots_collected == 16
    assert summary.total_executions == summary.total_cycles - 5
    assert summary.execution_success_rate == 1.0
    assert summary.unavailable_cycles == 5
    assert 0.99 <= summary.availability_ratio < 1.0
    assert summary.unexpected_failures == 0
    assert 0 < summary.worken_active_ms <= summary.simulated_elapsed_sec * 1000
    assert 4.0 <= summary.worken_active_hours <= 8.0
    assert summary.sync_skew_samples == summary.total_executions
    assert summary.sync_skew_p95_ms <= 500.0
    assert summary.fault_count == 2
    assert summary.estop_count == 1
    assert summary.manual_takeover_count == 2
    assert summary.human_review_pending_count > 0
    assert summary.pending_audit_logs_end == 0
    assert summary.offline_sync_recovered_total > 0
    assert summary.memory_peak_kib >= summary.memory_start_kib > 0
    assert summary.bound_port_types["motion"] == "FakeMotionPort"
    assert summary.safety_polls_executed <= int(28_800 / 5.0) + 10
    assert evaluate_soak_acceptance(summary) == []


def test_8h_soak_step_5s_and_short_run_never_exceed_wall_clock_worken():
    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=8 * 3600,
            step_interval_sec=5.0,
            snapshot_interval_sec=3600,
            realtime=False,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        )
    )
    assert summary.simulated_elapsed_sec == 28_800
    assert summary.worken_active_ms <= summary.simulated_elapsed_sec * 1000
    assert summary.worken_active_hours <= 8.0

    # 极短 5s 窗口验证：小时展示值亦不得因四舍五入越过 5/3600 小时
    short = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=5,
            step_interval_sec=5.0,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        )
    )
    assert short.worken_active_ms == 0
    assert "worken_active_ms=0" in evaluate_soak_acceptance(short)
    assert short.worken_active_hours <= short.simulated_elapsed_sec / 3600.0


def test_8h_soak_zero_fault_clean_run_on_8f_hall_site():
    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_8F_HALL,
            duration_sec=8 * 3600,
            step_interval_sec=20.0,
            snapshot_interval_sec=3600,
            realtime=False,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        )
    )

    assert summary.site_id == "wuhan_jiangan_8f_hall_sim"
    assert summary.run_status == "completed"
    assert summary.unavailable_cycles == 0
    assert summary.availability_ratio == 1.0
    assert summary.execution_success_rate == 1.0
    assert summary.pending_audit_logs_end == 0


def test_short_soak_injection_schedule_is_mutually_exclusive_and_ge_one():
    for total in (1, 2, 3, 4, 5, 6, 8, 12):
        faults, takeovers, estops = _build_injection_schedule(
            total,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        )
        assert all(1 <= c <= total for c in faults | takeovers | estops)
        assert faults.isdisjoint(takeovers)
        assert faults.isdisjoint(estops)
        assert takeovers.isdisjoint(estops)


def test_realtime_drift_overrun_reanchor_and_interrupt_safe_shutdown(tmp_path: Path):
    """验证漂移补偿、超时后重锚定（防无睡眠突发追赶）、中断停机与周期完成记账。"""
    checkpoint_file = tmp_path / "realtime_checkpoint.json"
    fake_mono = [100.0]
    fake_wall = [1_765_400_000.0]
    sleep_calls: list[float] = []
    motion = FakeMotionPort()

    class _SlowSecondMotion(FakeMotionPort):
        def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
            if len(self.played) == 1:
                # 模拟第 2 周期阻塞超时 16s
                fake_mono[0] += 16.0
                fake_wall[0] += 16.0
            return super().play_motion(motion_id, duration_ms, auto_reset)

    motion = _SlowSecondMotion()

    def _sleep(sec: float) -> None:
        sleep_calls.append(round(sec, 3))
        if len(sleep_calls) == 3:
            raise KeyboardInterrupt("模拟真机测试人工中断")
        fake_mono[0] += sec + 0.4
        fake_wall[0] += sec + 0.4

    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=60,
            step_interval_sec=10.0,
            snapshot_interval_sec=20,
            realtime=True,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            checkpoint_path=checkpoint_file,
        ),
        ports={"motion": motion},
        sleep_fn=_sleep,
        monotonic_fn=lambda: fake_mono[0],
        wall_time_fn=lambda: fake_wall[0],
    )

    assert summary.interrupted is True
    assert summary.run_status == "interrupted"
    # 周期 1 睡 10.0s；周期 2 补偿睡 9.6s 并阻塞 16s；周期 3 超时重锚定不睡；周期 4 睡眠时中断
    assert summary.completed_cycles == 3
    assert summary.in_progress_cycle == 4
    assert summary.overrun_cycles == 1
    assert sleep_calls[0] == 10.0
    assert sleep_calls[1] == 9.6
    # 中断时必须已主动触发安全停机（动作复位）
    assert len(motion.resets) >= 1
    assert checkpoint_file.exists()
    assert list(tmp_path.glob("*.tmp")) == []


def test_port_exceptions_batched_audit_readonly_lamp_and_partial_rejection(
    tmp_path: Path, cycle_clock,
):
    """验证端口异常计入 unexpected_failures、SQLite 分批补传清空、只读灯源与动作拒绝识别。"""

    class _FlakyKB(ScenarioHallKnowledgePort):
        def query_approved_kb(self, req, threshold):
            raise RuntimeError("模拟知识库临时断连")

    class _BatchedAudit(FakeAuditLogPort):
        """模拟 PR #9 SQLiteAuditLogStore 每次最多补传 5 条的分批行为。"""

        def sync_pending(self) -> int:
            if not self.online:
                return 0
            count = 0
            for entry in self.order:
                if not entry.synced:
                    entry.synced = True
                    count += 1
                    if count >= 5:
                        break
            return count

    class _ReadOnlySignal:
        def get_latest_lamp_state(self) -> SignalLampState:
            return SignalLampState(phase=LampPhase.RED, timestamp_ms=1_000_000_000)

    class _DynamicReadOnlySignal:
        def get_latest_lamp_state(self) -> SignalLampState:
            return SignalLampState(phase=LampPhase.RED, timestamp_ms=cycle_clock() - 100)

    # 1) KB 异常被捕获记录、分批审计终态清空为 0、只读灯源不误记故障周期
    ckpt = tmp_path / "flaky_ckpt.json"
    s1 = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=130,
            step_interval_sec=10.0,
            snapshot_interval_sec=60,
            inject_planned_faults=True,
            inject_manual_interventions=False,
            checkpoint_path=ckpt,
        ),
        ports={
            "hall_kb": _FlakyKB(),
            "audit": _BatchedAudit(),
            "signal": _DynamicReadOnlySignal(),
        },
    )
    assert s1.completed_cycles == 13
    assert s1.unexpected_failures == 1  # 第 12 周期 KB 抛错被捕获
    assert s1.unsupported_fault_injections == 2  # 只读灯源未误计为故障注入
    assert s1.fault_count == 0
    assert s1.pending_audit_logs_end == 0  # 多批补传彻底清空
    assert ckpt.exists()

    # 2) 未使用超长动作条目不影响实际执行的 6s 宣传动作调度次数
    actions = load_approved_actions(APPROVED_ACTIONS_YAML)
    unused_long = actions["helmet_reminder"].model_copy(
        update={"action_id": "unused_20s", "duration_ms": 20_000}
    )
    cfg_30s = SoakConfig(
        duration_sec=30,
        step_interval_sec=10.0,
        inject_planned_faults=False,
        inject_manual_interventions=False,
    )
    with patch(
        "tests.soak.soak_runner.load_approved_actions",
        return_value={**actions, "unused_20s": unused_long},
    ):
        s_unused = run_soak_test(cfg_30s)
    assert s_unused.total_executions == 3

    # 3) 运动端口拒绝动作（PARTIAL）必须计入非预期失败并使验收失败（非零退出）
    class _RejectMotion(FakeMotionPort):
        def play_motion(self, *args, **kwargs) -> bool:
            return False

    s_reject = run_soak_test(cfg_30s, ports={"motion": _RejectMotion()})
    assert s_reject.execution_success_rate == 0.0
    assert s_reject.unexpected_failures == 3
    assert s_reject.availability_ratio == 0.0
    assert evaluate_soak_acceptance(s_reject) != []

    # 4) 审计补传自身抛错也不得丢失终态报告与 checkpoint
    class _BrokenSyncAudit(FakeAuditLogPort):
        def sync_pending(self) -> int:
            raise RuntimeError("模拟审计远端同步失败")

    broken_ckpt = tmp_path / "broken_sync.json"
    s_broken = run_soak_test(
        SoakConfig(
            duration_sec=20,
            step_interval_sec=10.0,
            snapshot_interval_sec=10,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            checkpoint_path=broken_ckpt,
        ),
        ports={"audit": _BrokenSyncAudit(), "safety": FakeSafetyPort()},
    )
    assert s_broken.completed_cycles == 2
    assert s_broken.unexpected_failures >= 1
    assert broken_ckpt.exists()


def test_soak_runner_integrates_pr6_adapters_and_pr7_perception_ports(monkeypatch):
    """验证压测器同时直连 PR #6 仿真适配层与 PR #7 真实视觉/离线配时模块跑通联调。"""
    site_cfg = load_site_config(SITE_1F_RAMP)
    bundle = build_adapters_from_site_config(site_cfg)
    # 大厅问答与叫号依赖 TTS 播报，正向联调需开启仿真 TTS 引擎可用标志
    bundle.audio_port.tts_online = True  # type: ignore[attr-defined]
    rider = Detection("rider", (200, 180, 280, 320), 0.95)
    clock = ReplayClock()
    perception_svc, timing_advisor = build_peak_replay_ports(clock, monkeypatch, rider)
    audit = FakeAuditLogPort()

    def _feed_frames(cycle_no: int, ts_ms: int) -> None:
        perception_svc.process_frame(Frame(timestamp_ms=ts_ms - 33))
        perception_svc.process_frame(Frame(timestamp_ms=ts_ms))

    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=300,
            step_interval_sec=10.0,
            snapshot_interval_sec=150,
            realtime=False,
            inject_planned_faults=True,
            inject_manual_interventions=True,
        ),
        ports={
            **bundle.as_orchestrator_kwargs(),
            "perception": perception_svc,
            "timing": timing_advisor,
            "audit": audit,
        },
        vision_feed_fn=_feed_frames,
        vision_clock=clock,
    )

    assert summary.run_status == "completed"
    assert summary.completed_cycles == 30
    assert summary.unexpected_failures == 0
    assert summary.hall_audio_failures == 0
    assert summary.queue_audio_failures == 0
    assert summary.nav_cleanup_failures == 0
    assert summary.bound_port_types["motion"] == "SimMotionAdapter"
    assert summary.bound_port_types["perception"] == "PerceptionService"
    assert summary.bound_port_types["timing"] == "OfflineTimingAdvisor"
    (timing,) = [e for e in audit.order if e.category == "traffic_timing_recommendation"]
    assert timing.timestamp_ms == clock()
    assert timing.metadata["main_queue_len"] == 9
    assert timing.metadata["plan_id"] == "PLAN_MAIN_PEAK"
    assert timing.metadata["simulation_only"] is True
    assert summary.fault_count == 2
    assert summary.estop_count == 1
    assert summary.manual_takeover_count == 2
    assert summary.availability_ratio < 1.0
    assert summary.worken_active_ms <= summary.simulated_elapsed_sec * 1000
    assert all(
        st != NavTaskState.RUNNING for st in bundle.nav_port.tasks.values()  # type: ignore[attr-defined]
    )
    assert evaluate_soak_acceptance(summary) == []


def test_soak_replay_clock_checks_age_at_recommendation_and_recovers(monkeypatch):
    """虚拟推进两小时，按配时请求的时刻判断帧龄，拒绝异常帧后仍可恢复。"""
    clock = ReplayClock()
    service, advisor = build_peak_replay_ports(clock, monkeypatch)
    audit = FakeAuditLogPort()
    # 每 30 轮配时一次，配时比供帧晚 30 ms。None 表示这轮没有新帧。
    ages_ms = iter((0, 60_000, 60_001, -1, None, 30))
    request_times = []

    def feed(_cycle: int, ts_ms: int) -> None:
        assert clock() == ts_ms
        request_times.append(ts_ms + 30)
        age = next(ages_ms)
        if age is not None:
            service.process_frame(Frame(timestamp_ms=request_times[-1] - age))

    summary = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=7_200,
            step_interval_sec=40,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            track_memory=False,
        ),
        ports={"perception": service, "timing": advisor, "audit": audit},
        vision_feed_fn=feed,
        vision_clock=clock,
    )
    assert summary.run_status == "completed" and summary.completed_cycles == 180
    timings = [e for e in audit.order if e.category == "traffic_timing_recommendation"]
    assert [e.timestamp_ms for e in timings] == request_times
    assert [e.metadata["main_queue_len"] for e in timings] == [9, 9, 0, 0, 0, 9]
    assert [e.metadata["plan_id"] for e in timings] == [
        "PLAN_MAIN_PEAK", "PLAN_MAIN_PEAK", "NO_VALID_DATA",
        "NO_VALID_DATA", "NO_VALID_DATA", "PLAN_MAIN_PEAK",
    ]
    assert all(e.metadata["simulation_only"] and e.human_review_required for e in timings)
    assert summary.unexpected_failures == 3
    assert sum("NO_VALID_DATA" in note for note in summary.failure_notes) == 3
    assert "unexpected_failures=3" in evaluate_soak_acceptance(summary)


def test_soak_cli_entrypoint_writes_valid_json_report(tmp_path: Path):
    out_file = tmp_path / "soak_1h_report.json"
    rc = soak_cli_main(
        [
            "--site",
            str(SITE_1F_RAMP),
            "--hours",
            "1",
            "--step-sec",
            "30",
            "--output",
            str(out_file),
        ]
    )
    assert rc == 0
    assert out_file.exists()
    data = json.loads(out_file.read_text(encoding="utf-8"))
    assert data["run_status"] == "completed"
    assert data["planned_duration_sec"] == 3600
    assert data["availability_ratio"] < 1.0
    assert data["execution_success_rate"] == 1.0
    assert data["worken_active_ms"] <= data["simulated_elapsed_sec"] * 1000
    assert data["sync_skew_p95_ms"] <= 500.0
    assert data["pending_audit_logs_end"] == 0


def test_critical1_external_takeover_preserves_human_control_until_authorized_recovery():
    """回归 Critical 1：关闭计划介入后，外部接管在双分支均不被撤回，经授权归还后方可继续。"""
    from tests.scenarios.helpers import build_scenario_orchestrator

    # 1) 异常捕获分支：第 2 周期外部接管抛 RuntimeError，后续保持 HUMAN/MANUAL_OVERRIDE 且零自动恢复
    captured_orch_a: list[MissionOrchestrator] = []
    orig_build = build_scenario_orchestrator

    def _build_with_takeover_on_exc(*args, **kwargs):
        orch, ports = orig_build(*args, **kwargs)
        captured_orch_a.append(orch)
        orig_step = orch.handle_traffic_publicity_step
        calls = {"n": 0}

        def _wrapped_step(*s_args, **s_kwargs):
            calls["n"] += 1
            if calls["n"] == 2:
                orch.takeover_manual("field_op", "现场外部接管演练", now_ms=s_kwargs["now_ms"])
            return orig_step(*s_args, **s_kwargs)

        orch.handle_traffic_publicity_step = _wrapped_step  # type: ignore[method-assign]
        return orch, ports

    audit_a = FakeAuditLogPort()
    with patch(
        "tests.soak.soak_runner.build_scenario_orchestrator",
        side_effect=_build_with_takeover_on_exc,
    ):
        s_exc = run_soak_test(
            SoakConfig(
                duration_sec=50,
                step_interval_sec=10.0,
                inject_planned_faults=False,
                inject_manual_interventions=False,
            ),
            ports={"audit": audit_a},
        )

    assert captured_orch_a[0].control_owner == ControlOwner.HUMAN
    assert captured_orch_a[0].scene == SceneMode.MANUAL_OVERRIDE
    assert s_exc.final_control_owner == "HUMAN"
    assert s_exc.final_scene == "MANUAL_OVERRIDE"
    assert s_exc.total_executions == 1  # 仅第 1 周期执行，第 2 周期接管后后续宣传为 0
    assert not any(
        e.category == "manual_recovery" and "soak_op" in e.human_annotation
        for e in audit_a.order
    )
    assert evaluate_soak_acceptance(s_exc) != []

    # 2) 未完整接受分支：返回 executed=False 且同时处于外部接管，公共恢复入口同样不得撤回人工控制权
    captured_orch_b: list[MissionOrchestrator] = []

    def _build_with_partial_and_takeover(*args, **kwargs):
        orch, ports = orig_build(*args, **kwargs)
        captured_orch_b.append(orch)
        orig_step = orch.handle_traffic_publicity_step
        calls = {"n": 0}

        def _wrapped_step(*s_args, **s_kwargs):
            calls["n"] += 1
            if calls["n"] == 2:
                orch.takeover_manual(
                    "field_op", "未完整接受分支外部接管", now_ms=s_kwargs["now_ms"]
                )
                return ArbitrationDecision(False, "外部人工接管拦截", SceneMode.MANUAL_OVERRIDE)
            return orig_step(*s_args, **s_kwargs)

        orch.handle_traffic_publicity_step = _wrapped_step  # type: ignore[method-assign]
        return orch, ports

    audit_b = FakeAuditLogPort()
    with patch(
        "tests.soak.soak_runner.build_scenario_orchestrator",
        side_effect=_build_with_partial_and_takeover,
    ):
        s_unacc = run_soak_test(
            SoakConfig(
                duration_sec=50,
                step_interval_sec=10.0,
                inject_planned_faults=False,
                inject_manual_interventions=False,
            ),
            ports={"audit": audit_b},
        )

    assert captured_orch_b[0].control_owner == ControlOwner.HUMAN
    assert captured_orch_b[0].scene == SceneMode.MANUAL_OVERRIDE
    assert s_unacc.total_executions == 1
    assert not any(
        e.category == "manual_recovery" and "soak_op" in e.human_annotation
        for e in audit_b.order
    )

    # 3) 经外部授权主动归还控制权后，后续周期自动恢复宣传
    captured_orch_c: list[MissionOrchestrator] = []

    def _build_with_authorized_return(*args, **kwargs):
        orch, ports = orig_build(*args, **kwargs)
        captured_orch_c.append(orch)
        orig_poll = orch.poll_safety_monitors
        polls = {"n": 0}

        def _wrapped_poll(*p_args, **p_kwargs):
            polls["n"] += 1
            res = orig_poll(*p_args, **p_kwargs)
            if polls["n"] == 2:
                orch.takeover_manual("field_op", "第2周期外部接管", now_ms=p_kwargs["now_ms"])
            elif polls["n"] == 4:
                orch.confirm_recovery("field_op", "第4周期现场人工归还", now_ms=p_kwargs["now_ms"])
            return res

        orch.poll_safety_monitors = _wrapped_poll  # type: ignore[method-assign]
        return orch, ports

    audit_c = FakeAuditLogPort()
    with patch(
        "tests.soak.soak_runner.build_scenario_orchestrator",
        side_effect=_build_with_authorized_return,
    ):
        s_ret = run_soak_test(
            SoakConfig(
                duration_sec=50,
                step_interval_sec=10.0,
                inject_planned_faults=False,
                inject_manual_interventions=False,
            ),
            ports={"audit": audit_c},
        )

    assert captured_orch_c[0].control_owner == ControlOwner.AUTO
    assert s_ret.final_control_owner == "AUTO"
    assert s_ret.total_executions == 3  # 第 1、4、5 周期执行，第 2、3 周期保持人工接管
    assert not any(
        e.category == "manual_recovery" and "soak_op" in e.human_annotation
        for e in audit_c.order
    )
    recovered = [e for e in audit_c.order if e.category == "manual_recovery"]
    assert len(recovered) == 1 and recovered[0].result == "RECOVERED"
    assert "field_op" in recovered[0].human_annotation


def test_critical2_per_channel_shutdown_on_hal_error_and_false_receipt(tmp_path: Path):
    """回归 Critical 2：无 trace 停音抛错独立复位动作与导航；停机返回 False 保留失败态。"""
    from orchestrator.sync_executor import SyncExecutionReceipt

    # 1) 动作已接受、音频无 trace、HAL 停音抛错的中断场景
    class _AudioFailAndHalCrash(FakeAudioPort):
        def play_media_file(self, file_name: str, trace_id: str, domain: str = "wuhan_traffic"):
            self.media_calls.append((file_name, trace_id))
            return False, trace_id

        def stop_hal_audio(self) -> bool:
            self.hal_stops += 1
            raise RuntimeError("模拟 HAL 停音 RPC 超时")

    motion_a = FakeMotionPort()
    audio_a = _AudioFailAndHalCrash()
    nav_a = FakeNavPort()
    ckpt_a = tmp_path / "crit2_hal_crash.json"

    orig_safety = FakeSafetyPort()
    orig_get_emg = orig_safety.get_emergency_state

    before_interrupt = []

    def _interrupt_after_patrol():
        # 监控还会在提交前复查。以巡逻实际在途为中断条件，避免依赖读取次数。
        if nav_a.active_tasks:
            before_interrupt.append(
                (list(motion_a.resets), list(motion_a.played), set(nav_a.active_tasks))
            )
            raise KeyboardInterrupt("模拟带活跃导航的中断")
        return orig_get_emg()

    orig_safety.get_emergency_state = _interrupt_after_patrol  # type: ignore[method-assign]

    s_a = run_soak_test(
        SoakConfig(
            duration_sec=500,
            step_interval_sec=10.0,
            snapshot_interval_sec=200,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            max_consecutive_failures=100,
            checkpoint_path=ckpt_a,
        ),
        ports={"motion": motion_a, "audio": audio_a, "nav": nav_a, "safety": orig_safety},
    )

    assert s_a.interrupted is True
    assert s_a.run_status == "interrupted"
    assert audio_a.hal_stops == 1
    [(compensations, played, pending_nav)] = before_interrupt
    assert pending_nav and played and played == motion_a.played
    assert len(played) == len(audio_a.media_calls)
    # 按契约版本选择期望值，不根据已发生的复位次数推断所测行为。
    if hasattr(SyncExecutionReceipt, "compensation_reset_ok"):
        expected = [motion_id for motion_id, _ in played]
        assert compensations == motion_a.resets[:-1] == expected
        # 已补偿的动作无活跃 ID，HAL 超时仍须恰好执行一次通用复位。
        assert motion_a.resets[-1:] == [""]
    else:
        # 旧执行器保留最后一次已受理的动作，退出时必须按该 ID 恰好复位一次。
        assert compensations == []
        assert motion_a.resets == [played[-1][0]]
    assert set(pending_nav) <= set(nav_a.cancelled_tasks)
    assert len(nav_a.cancelled_tasks) >= 1
    assert nav_a.active_tasks == {}
    assert s_a.shutdown_status["attempted"] is True
    assert s_a.shutdown_status["all_stopped"] is False
    assert s_a.shutdown_status["channels"]["motion"] == "stopped"
    assert s_a.shutdown_status["channels"]["audio_hal"] == "failed"
    assert s_a.shutdown_status["channels"]["nav"] == "stopped"
    assert "未完全成功" in s_a.abort_reason
    ckpt_a_data = json.loads(ckpt_a.read_text(encoding="utf-8"))
    assert ckpt_a_data["shutdown_status"]["all_stopped"] is False
    assert evaluate_soak_acceptance(s_a) != []

    # 2) 停机回执返回 False（不抛错）：报告与 checkpoint 必须保留失败状态，且验收/CLI 非零
    class _ResetFalseMotion(FakeMotionPort):
        def reset_motion(self, motion_id: str = "") -> bool:
            self.resets.append(motion_id)
            return False

    ckpt_b = tmp_path / "crit2_false_receipt.json"
    safety_b = FakeSafetyPort()
    polls_b = {"n": 0}
    orig_emg_b = safety_b.get_emergency_state

    def _interrupt_cycle2():
        polls_b["n"] += 1
        if polls_b["n"] == 3:
            raise KeyboardInterrupt("模拟停机返回 False 中断")
        return orig_emg_b()

    safety_b.get_emergency_state = _interrupt_cycle2  # type: ignore[method-assign]
    s_b = run_soak_test(
        SoakConfig(
            duration_sec=30,
            step_interval_sec=10.0,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            checkpoint_path=ckpt_b,
        ),
        ports={"motion": _ResetFalseMotion(), "safety": safety_b},
    )

    assert s_b.shutdown_status["attempted"] is True
    assert s_b.shutdown_status["all_stopped"] is False
    assert s_b.shutdown_status["channels"]["motion"] == "failed"
    assert "未完全成功" in s_b.abort_reason
    ckpt_b_data = json.loads(ckpt_b.read_text(encoding="utf-8"))
    assert ckpt_b_data["shutdown_status"]["channels"]["motion"] == "failed"
    assert ckpt_b_data["shutdown_status"]["all_stopped"] is False
    assert evaluate_soak_acceptance(s_b) != []
    with patch("tests.soak.soak_runner.run_soak_test", return_value=s_b):
        assert soak_cli_main(["--hours", "0.1"]) == 2


def test_high2_unified_teardown_on_pending_count_error_final_sync_interrupt_and_disk_denied(
    tmp_path: Path,
):
    """回归 High-2：pending_count 抛错、终态补传中断与磁盘拒写均走统一收尾并保留有效 checkpoint。"""
    # 1) 周期 pending_count() 抛错 -> 停机 + 生成可读 checkpoint + 显式未知余量 + 验收非零
    class _BrokenPendingAudit(FakeAuditLogPort):
        def __init__(self) -> None:
            super().__init__()
            self.fail_pending = False

        def pending_count(self) -> int:
            if self.fail_pending:
                raise RuntimeError("模拟 SQLite pending_count IO 损坏")
            return super().pending_count()

        def sync_pending(self) -> int:
            self.fail_pending = True
            return super().sync_pending()

    motion_1 = FakeMotionPort()
    ckpt_1 = tmp_path / "high2_pending_err.json"
    s_1 = run_soak_test(
        SoakConfig(
            duration_sec=30,
            step_interval_sec=10.0,
            snapshot_interval_sec=10,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            checkpoint_path=ckpt_1,
        ),
        ports={"motion": motion_1, "audit": _BrokenPendingAudit()},
    )
    assert s_1.run_status == "aborted"
    assert s_1.completed_cycles == 1
    assert s_1.pending_audit_logs_end is None
    assert s_1.audit_drain_status == "unknown"
    assert s_1.shutdown_status["attempted"] is True
    assert len(motion_1.resets) >= 1
    assert ckpt_1.exists()
    data_1 = json.loads(ckpt_1.read_text(encoding="utf-8"))
    assert data_1["run_status"] == "aborted"
    assert data_1["completed_cycles"] == 1
    assert data_1["pending_audit_logs_end"] is None
    assert data_1["abort_reason"] != ""
    assert evaluate_soak_acceptance(s_1) != []

    # 2) 终态补传阶段抛出 KeyboardInterrupt -> 实际停机并覆写 checkpoint 为 interrupted
    class _InterruptOnFinalSyncAudit(FakeAuditLogPort):
        def __init__(self) -> None:
            super().__init__()
            self.sync_calls = 0

        def sync_pending(self) -> int:
            self.sync_calls += 1
            # 第 1 次在周期快照内返回 0（留下待补传日志，周期 checkpoint 写入 completed）；
            # 第 2 次进入终态补传时注入 KeyboardInterrupt
            if self.sync_calls == 1:
                return 0
            raise KeyboardInterrupt("模拟终态补传期间人工中断")

    motion_2 = FakeMotionPort()
    ckpt_2 = tmp_path / "high2_final_sync_interrupt.json"
    s_2 = run_soak_test(
        SoakConfig(
            duration_sec=20,
            step_interval_sec=10.0,
            snapshot_interval_sec=20,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            checkpoint_path=ckpt_2,
        ),
        ports={"motion": motion_2, "audit": _InterruptOnFinalSyncAudit()},
    )
    assert s_2.interrupted is True
    assert s_2.run_status == "interrupted"
    assert s_2.completed_cycles == 2
    assert s_2.shutdown_status["attempted"] is True
    assert len(motion_2.resets) >= 1
    data_2 = json.loads(ckpt_2.read_text(encoding="utf-8"))
    assert data_2["run_status"] == "interrupted"
    assert data_2["interrupted"] is True
    assert data_2["completed_cycles"] == 2
    assert evaluate_soak_acceptance(s_2) != []

    # 3) 模拟磁盘拒写：保留旧 checkpoint、无 .tmp 残留、停机执行、明确抛 OSError 且 CLI 返回非零
    ckpt_3 = tmp_path / "high2_readonly.json"
    original_content = '{"sentinel": "keep_old_checkpoint"}\n'
    ckpt_3.write_text(original_content, encoding="utf-8")
    motion_3 = FakeMotionPort()

    with (
        patch(
            "tests.soak.soak_runner.os.replace",
            side_effect=PermissionError("模拟磁盘拒写"),
        ),
        pytest.raises(OSError, match="落盘失败"),
    ):
        run_soak_test(
            SoakConfig(
                duration_sec=20,
                step_interval_sec=10.0,
                snapshot_interval_sec=10,
                inject_planned_faults=False,
                inject_manual_interventions=False,
                checkpoint_path=ckpt_3,
            ),
            ports={"motion": motion_3},
        )
    assert len(motion_3.resets) >= 1
    assert ckpt_3.read_text(encoding="utf-8") == original_content
    assert list(tmp_path.glob("high2_readonly.json.*.tmp")) == []

    with patch(
        "tests.soak.soak_runner.os.replace",
        side_effect=PermissionError("模拟磁盘拒写"),
    ):
        rc_disk = soak_cli_main(
            [
                "--hours",
                "0.02",
                "--step-sec",
                "10",
                "--no-faults",
                "--no-interventions",
                "--output",
                str(ckpt_3),
            ]
        )
    assert rc_disk == 2
    assert ckpt_3.read_text(encoding="utf-8") == original_content


def test_high5_site_patrol_config_advances_waypoints_and_cleans_up_on_exit():
    """回归 High-5：两站按各自 YAML 地图与航点推进，正常终态零残留导航，取消失败清晰可见。"""

    class _RecordingNavPort(FakeNavPort):
        def __init__(self, fail_cancel: bool = False) -> None:
            super().__init__()
            self.dispatched: list[tuple[int, int]] = []
            self.fail_cancel = fail_cancel

        def navigate_to_goal(self, map_id: int, target_id: int, task_id: int = 0):
            self.dispatched.append((map_id, target_id))
            return super().navigate_to_goal(map_id, target_id, task_id)

        def cancel_task(self, task_id: str) -> bool:
            if self.fail_cancel:
                return False
            return super().cancel_task(task_id)

    # 8 楼站点：map_id=1，90 周期触发两次巡逻 -> 航点从 101 推进到 102，终态零活跃任务
    nav_8f = _RecordingNavPort()
    s_8f = run_soak_test(
        SoakConfig(
            site_config_path=SITE_8F_HALL,
            duration_sec=900,
            step_interval_sec=10.0,
            snapshot_interval_sec=900,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        ),
        ports={"nav": nav_8f},
    )
    assert nav_8f.dispatched == [(1, 101), (1, 102)]
    assert nav_8f.active_tasks == {}
    assert len(nav_8f.cancelled_tasks) == 2
    assert s_8f.nav_cleanup_failures == 0
    assert evaluate_soak_acceptance(s_8f) == []

    # 1 层站点：map_id=2，90 周期触发两次巡逻 -> 航点从 201 推进到 202，终态零活跃任务
    nav_1f = _RecordingNavPort()
    s_1f = run_soak_test(
        SoakConfig(
            site_config_path=SITE_1F_RAMP,
            duration_sec=900,
            step_interval_sec=10.0,
            snapshot_interval_sec=900,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        ),
        ports={"nav": nav_1f},
    )
    assert nav_1f.dispatched == [(2, 201), (2, 202)]
    assert nav_1f.active_tasks == {}
    assert len(nav_1f.cancelled_tasks) == 2
    assert s_1f.nav_cleanup_failures == 0
    assert evaluate_soak_acceptance(s_1f) == []

    # 取消失败可见且阻塞验收
    nav_fail = _RecordingNavPort(fail_cancel=True)
    s_fail = run_soak_test(
        SoakConfig(
            site_config_path=SITE_8F_HALL,
            duration_sec=900,
            step_interval_sec=10.0,
            snapshot_interval_sec=900,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        ),
        ports={"nav": nav_fail},
    )
    assert s_fail.nav_cleanup_failures >= 1
    assert s_fail.unexpected_failures >= 1
    assert evaluate_soak_acceptance(s_fail) != []


def test_high3_partial_execution_busy_guard_and_receipt_duration_without_order(cycle_clock):
    """回归 High-3 与 Medium-3：部分接受保留占用（>=6000ms），无 .order 按 receipt 取时长。"""
    # 1) 15s、5s 步长，6s 动作接受但音频拒绝 -> 仅下发 2 次，相邻间隔 >= 6000ms
    class _RejectMediaAudio(FakeAudioPort):
        def play_media_file(self, file_name: str, trace_id: str, domain: str = "wuhan_traffic"):
            self.media_calls.append((file_name, trace_id))
            return False, trace_id

    dispatch_ts: list[int] = []

    class _TimedMotion(FakeMotionPort):
        def __init__(self, clock_box: dict[str, int]) -> None:
            super().__init__()
            self._clock_box = clock_box

        def play_motion(self, motion_id: str, duration_ms: int, auto_reset: bool = True) -> bool:
            dispatch_ts.append(self._clock_box["now_ms"])
            return super().play_motion(motion_id, duration_ms, auto_reset)

    clock_box = {"now_ms": 1_000_000}
    orig_signal = FakeSignalSourcePort(
        SignalLampState(phase=LampPhase.GREEN, timestamp_ms=1_000_000)
    )

    class _TrackingSignal(FakeSignalSourcePort):
        def get_latest_lamp_state(self) -> SignalLampState:
            clock_box["now_ms"] = self.lamp.timestamp_ms + 100
            return super().get_latest_lamp_state()

    motion_p = _TimedMotion(clock_box)
    s_partial = run_soak_test(
        SoakConfig(
            duration_sec=15,
            step_interval_sec=5.0,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        ),
        ports={
            "motion": motion_p,
            "audio": _RejectMediaAudio(),
            "signal": _TrackingSignal(orig_signal.lamp),
        },
    )
    assert len(motion_p.played) == 2
    assert len(dispatch_ts) == 2
    assert dispatch_ts[1] - dispatch_ts[0] >= 6_000
    assert s_partial.unexpected_failures == 2
    assert evaluate_soak_acceptance(s_partial) != []

    # 2) 只读绿灯源 + 无 .order 审计端口 + 未使用 20s 红灯动作 -> 60s/10s 步长精确执行 6 次
    class _ReadOnlyGreenSignal:
        def get_latest_lamp_state(self) -> SignalLampState:
            return SignalLampState(phase=LampPhase.GREEN, timestamp_ms=cycle_clock() - 100)

    class _OrderlessAuditPort:
        def __init__(self) -> None:
            self._pending: list[AuditLogEntry] = []

        def append_event(self, entry: AuditLogEntry) -> bool:
            self._pending.append(entry)
            return True

        def pending_count(self) -> int:
            return len(self._pending)

        def sync_pending(self) -> int:
            n = len(self._pending)
            self._pending.clear()
            return n

        def health_check(self) -> bool:
            return True

    actions = load_approved_actions(APPROVED_ACTIONS_YAML)
    long_red = actions["traffic_stop_publicity"].model_copy(
        update={"action_id": "unused_red_20s", "duration_ms": 20_000}
    )
    with patch(
        "tests.soak.soak_runner.load_approved_actions",
        return_value={"unused_red_20s": long_red, **actions},
    ):
        s_ro = run_soak_test(
            SoakConfig(
                duration_sec=60,
                step_interval_sec=10.0,
                inject_planned_faults=False,
                inject_manual_interventions=False,
            ),
            ports={"signal": _ReadOnlyGreenSignal(), "audit": _OrderlessAuditPort()},
        )
    assert s_ro.total_executions == 6
    assert s_ro.unexpected_failures == 0
    assert evaluate_soak_acceptance(s_ro) == []


def test_high4_business_audio_failures_and_audit_backlog_reject_acceptance():
    """回归 High-4：禁用 TTS 检出 3+2 失败；未清账积压 7 条使验收与 CLI 非零；纯离线明示待同步。"""
    # 1) 禁用 TTS：360s/10s=36 周期 -> 大厅 3 次 (12,24,36) + 叫号 2 次 (18,36) 均被检出
    s_no_tts = run_soak_test(
        SoakConfig(
            duration_sec=360,
            step_interval_sec=10.0,
            snapshot_interval_sec=360,
            inject_planned_faults=False,
            inject_manual_interventions=False,
        ),
        ports={"audio": FakeAudioPort(tts_available=False)},
    )
    assert s_no_tts.hall_audio_failures == 3
    assert s_no_tts.queue_audio_failures == 2
    assert s_no_tts.unexpected_failures == 5
    violations_tts = evaluate_soak_acceptance(s_no_tts)
    assert any("hall_audio_failures=3" in v for v in violations_tts)
    assert any("queue_audio_failures=2" in v for v in violations_tts)

    # 2) 无接收端确认的审计积压（终态剩余 7 条）：要求清账时验收与 CLI 必须非零
    class _UnackedBacklogAudit(FakeAuditLogPort):
        def __init__(self, target_backlog: int = 7) -> None:
            super().__init__(online=False)
            self._target_backlog = target_backlog

        def sync_pending(self) -> int:
            return 0

        def pending_count(self) -> int:
            return self._target_backlog

    s_backlog = run_soak_test(
        SoakConfig(
            duration_sec=60,
            step_interval_sec=10.0,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            require_audit_drain=True,
        ),
        ports={"audit": _UnackedBacklogAudit(7)},
    )
    assert s_backlog.pending_audit_logs_end == 7
    assert s_backlog.audit_drain_status == "pending_backlog"
    assert any("pending_audit_logs_end=7" in v for v in evaluate_soak_acceptance(s_backlog))

    # 真实 CLI 子入口在未清账积压下退出非零（2）
    from tests.scenarios.helpers import build_scenario_orchestrator

    orig_build = build_scenario_orchestrator

    def _build_with_unacked_audit(*args, **kwargs):
        overrides = dict(kwargs.get("port_overrides") or {})
        overrides["audit"] = _UnackedBacklogAudit(7)
        kwargs["port_overrides"] = overrides
        return orig_build(*args, **kwargs)

    with patch(
        "tests.soak.soak_runner.build_scenario_orchestrator",
        side_effect=_build_with_unacked_audit,
    ):
        rc_backlog = soak_cli_main(
            ["--hours", "0.02", "--step-sec", "10", "--no-faults", "--no-interventions"]
        )
        rc_offline = soak_cli_main(
            [
                "--hours",
                "0.02",
                "--step-sec",
                "10",
                "--no-faults",
                "--no-interventions",
                "--offline-retain-only",
            ]
        )
    assert rc_backlog == 2
    assert rc_offline == 0

    # 3) 纯离线留存模式明示尚待同步
    s_offline = run_soak_test(
        SoakConfig(
            duration_sec=60,
            step_interval_sec=10.0,
            inject_planned_faults=False,
            inject_manual_interventions=False,
            require_audit_drain=False,
        ),
        ports={"audit": _UnackedBacklogAudit(7)},
    )
    assert s_offline.pending_audit_logs_end == 7
    assert s_offline.audit_drain_status == "pending_offline"
    assert evaluate_soak_acceptance(s_offline) == []


@pytest.mark.parametrize(
    ("port", "method", "channel", "faults", "manual", "duration"),
    [
        ("motion", "reset_motion", "motion_reset", True, False, 120),
        ("audio", "stop_hal_audio", "hal_audio_stopped", False, True, 120),
        ("audio", "stop_tts", "tts_stopped", False, True, 120),
        ("safety", "trigger_software_estop", "trigger_software_estop", False, True, 120),
        ("nav", "cancel_task", "cancel_task", False, True, 2000),
    ],
)
def test_planned_stop_failure_aborts_without_recovery(
    port, method, channel, faults, manual, duration,
):
    """演练失败不得继续，后续补停成功也不能抹去失败回执。"""
    ports = {
        "motion": FakeMotionPort(), "audio": FakeAudioPort(), "nav": FakeNavPort(),
        "safety": FakeSafetyPort(), "audit": FakeAuditLogPort(),
    }
    with patch.object(ports[port], method, return_value=False):
        summary = run_soak_test(
            SoakConfig(
                duration_sec=duration, inject_planned_faults=faults,
                inject_manual_interventions=manual, track_memory=False,
            ),
            ports=ports,
        )
    assert summary.run_status == "aborted"
    assert channel in summary.abort_reason
    assert summary.shutdown_status["attempted"]
    assert summary.unexpected_failures > 0
    assert summary.completed_cycles < summary.total_cycles
    assert evaluate_soak_acceptance(summary)
    assert ports["audit"].order[-1].category != "manual_recovery"
    if port == "safety":
        assert summary.final_scene == "ESTOP"


def test_checkpoints_stay_running_until_final_settlement(tmp_path):
    from dataclasses import replace

    from tests.soak import soak_runner

    captures = []
    write = soak_runner._atomic_write_json

    def capture(path, payload):
        write(path, payload)
        captures.append(soak_runner.SoakSummary(**json.loads(path.read_text(encoding="utf-8"))))

    with patch.object(soak_runner, "_atomic_write_json", capture):
        final = run_soak_test(
            SoakConfig(
                duration_sec=120, snapshot_interval_sec=30, track_memory=False,
                checkpoint_path=tmp_path / "checkpoint.json",
            )
        )
    assert [s.completed_cycles for s in captures] == [3, 6, 9, 12, 12]
    for snap in captures[:-1]:
        assert snap.run_status == "running"
        assert evaluate_soak_acceptance(snap)
    assert captures[-1].run_status == final.run_status == "completed"
    assert not evaluate_soak_acceptance(captures[-1])
    assert evaluate_soak_acceptance(replace(final, completed_cycles=3))
    assert evaluate_soak_acceptance(replace(final, in_progress_cycle=12))


def test_planned_stop_error_rejects_cli_and_prevents_recovery(tmp_path):
    output = tmp_path / "aborted.json"
    with (
        patch.object(FakeMotionPort, "reset_motion", side_effect=TimeoutError("reset")),
        patch.object(MissionOrchestrator, "confirm_recovery") as recover,
    ):
        rc = soak_cli_main(["--hours", "0.1", "--output", str(output)])
    assert rc == 2
    recover.assert_not_called()
    data = json.loads(output.read_text(encoding="utf-8"))
    assert data["run_status"] == "aborted"
    assert data["shutdown_status"]["attempted"]
    assert data["unexpected_failures"] >= 1

def test_qa_gate_observes_writes_and_queue_and_exact_duration():
    from tests.fakes.in_memory_ports import FakeQueueCallPort

    class RejectAudit(FakeAuditLogPort):
        def append_event(self, entry):
            return False

    class EmptyQueue(FakeQueueCallPort):
        def fetch_next_call(self):
            return None

    cfg = SoakConfig(
        duration_sec=181,
        step_interval_sec=10.0,
        inject_planned_faults=False,
        inject_manual_interventions=False,
    )
    ok = run_soak_test(cfg)
    assert ok.completed_cycles == 18 and ok.simulated_elapsed_sec == 181
    assert ok.actual_monotonic_elapsed_sec < ok.simulated_elapsed_sec
    assert ok.expected_queue_calls == 1
    assert not evaluate_soak_acceptance(ok)
    bad = run_soak_test(cfg, ports={"audit": RejectAudit(), "queue": EmptyQueue()})
    errors = evaluate_soak_acceptance(bad)
    assert bad.pending_audit_logs_end == 0 and bad.audit_unique_writes == 0
    assert bad.audit_write_rejections > 0 and bad.missing_queue_calls == 1
    assert any("audit_writes=" in error for error in errors)
    assert any("missing_queue_calls=" in error for error in errors)


def test_soak_queue_uses_public_contract_without_fake_queue_attr():
    """A standard port has only the two QueueCallPort methods."""
    from tests.fakes.in_memory_ports import FakeQueueCallPort

    class ContractOnlyQueue:
        def __init__(self):
            self._inner = FakeQueueCallPort()
            self.submitted = []

        def fetch_next_call(self):
            return self._inner.fetch_next_call()

        def submit_manual_call(self, ticket_no, window_id, operator_id, timestamp_ms):
            self.submitted.append(ticket_no)
            return self._inner.submit_manual_call(ticket_no, window_id, operator_id, timestamp_ms)

    queue = ContractOnlyQueue()
    assert not hasattr(queue, "queue")
    audit = FakeAuditLogPort()
    summary = run_soak_test(
        SoakConfig(
            duration_sec=360, step_interval_sec=10.0,
            inject_planned_faults=False, inject_manual_interventions=False,
        ),
        ports={"queue": queue, "audit": audit},
    )
    assert summary.expected_queue_calls == 2
    assert summary.missing_queue_calls == 0, summary.failure_notes
    assert queue.submitted == ["M0018", "M0036"]
    assert [e.result for e in audit.order if e.category == "queue_call"] == ["CALLED", "CALLED"]
    assert evaluate_soak_acceptance(summary) == []


@pytest.mark.parametrize("interrupt_tail", [True, False], ids=["ctrl-c", "normal"])
def test_realtime_soak_tail_uses_protected_shutdown(tmp_path: Path, interrupt_tail):
    """A partial trailing interval is part of the protected real-time run."""
    checkpoint = tmp_path / "trailing-checkpoint.json"
    elapsed = 0.0
    delays = []
    audio = FakeAudioPort()

    def sleep(sec):
        nonlocal elapsed
        delays.append(sec)
        if interrupt_tail and sec == 1.0:
            raise KeyboardInterrupt("interrupt only during trailing interval")
        elapsed += sec

    try:
        summary = run_soak_test(
            SoakConfig(
                duration_sec=11, step_interval_sec=5.0, realtime=True, snapshot_interval_sec=5,
                checkpoint_path=checkpoint,
                inject_planned_faults=False, inject_manual_interventions=False,
            ),
            ports={"audio": audio},
            sleep_fn=sleep, monotonic_fn=lambda: elapsed,
            wall_time_fn=lambda: 1000.0 + elapsed,
        )
    except KeyboardInterrupt:
        data = json.loads(checkpoint.read_text(encoding="utf-8"))
        pytest.fail(
            f"tail interruption escaped; checkpoint={data['run_status']}; "
            f"HAL stops={audio.hal_stops}"
        )
    assert delays == [5.0, 5.0, 1.0]
    assert summary.completed_cycles == 2 and summary.in_progress_cycle is None
    data = json.loads(checkpoint.read_text(encoding="utf-8"))
    assert data["run_status"] == summary.run_status
    if interrupt_tail:
        assert summary.interrupted and summary.run_status == "interrupted"
        assert summary.simulated_elapsed_sec == 10
        assert summary.shutdown_status["attempted"] and data["shutdown_status"]["attempted"]
        assert audio.hal_stops >= 1
        assert evaluate_soak_acceptance(summary)
    else:
        assert not summary.interrupted and summary.run_status == "completed"
        assert summary.simulated_elapsed_sec == 11
        assert not summary.shutdown_status["attempted"]
        assert evaluate_soak_acceptance(summary) == []
