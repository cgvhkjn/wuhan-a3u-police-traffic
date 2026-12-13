"""双源叫号、动作与语音同步（P95 <= 0.5s）及手动停止/急停恢复验收测试（Issue #2）。

覆盖验收项：
1. 车管所双源叫号各 20 条（授权接口 20 条 + 人工后台录入入队出队 20 条，含直传路径与补传去重）；
2. 标准动作与离线语音同步 20 轮，统计起始差 P95 <= 0.5s（500ms），验证无 Wi-Fi 优先 PlayMediaFile；
3. 5 次活跃任务手动随时停止（完整覆盖宣传/叫号播报/巡逻导航三类活跃任务联动取消）及急停恢复闭环。
"""

from __future__ import annotations

import math

import pytest

from contracts import (
    AuthorizedCommand,
    ControlOwner,
    EmergencyState,
    LampPhase,
    QueueCallRecord,
    QueueSource,
    SceneMode,
    SignalLampState,
)
from orchestrator.sync_executor import SyncActionAudioExecutor
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator


def _calc_p95(samples_ms: list[float]) -> float:
    assert samples_ms, "同步起始差样本不能为空"
    ordered = sorted(samples_ms)
    idx = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return round(ordered[idx], 2)


def _assert_queue_audio_accepted(log, ticket_no, audio, prior_tts_calls):
    assert log.result == "CALLED", f"{ticket_no}: {log.result}"
    calls = audio.tts_calls[prior_tts_calls:]
    assert len(calls) == 1
    speech, request_trace = calls[0]
    assert ticket_no in speech
    assert log.trace_id == f"{request_trace}_srv01"


def test_dual_source_queue_calls_20_api_and_20_manual_with_offline_sync():
    orch, ports = build_scenario_orchestrator(SITE_8F_HALL, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    windows = ("W01", "W02", "W03")

    for i in range(20):
        win_id = windows[i % len(windows)]
        ts = 10_000 + i * 1_000
        ports["queue"].queue.append(
            QueueCallRecord(
                ticket_no=f"A{i + 1:03d}",
                window_id=win_id,
                source=QueueSource.API,
                timestamp_ms=ts,
            )
        )
        prior_tts_calls = len(ports["audio"].tts_calls)
        rec = orch.handle_queue_call(now_ms=ts + 100)
        assert rec is not None
        assert rec.ticket_no == f"A{i + 1:03d}"
        assert rec.source == QueueSource.API
        log = ports["audit"].order[-1]
        _assert_queue_audio_accepted(log, rec.ticket_no, ports["audio"], prior_tts_calls)
        assert log.category == "queue_call"
        assert log.metadata["source"] == "api"
        assert "授权测试叫号" in log.human_annotation

    assert ports["queue"].queue == []

    for i in range(20):
        win_id = windows[i % len(windows)]
        ts = 40_000 + i * 1_000
        ports["queue"].submit_manual_call(
            ticket_no=f"M{i + 1:03d}",
            window_id=win_id,
            operator_id="staff_jiangan_01",
            timestamp_ms=ts,
        )
        prior_tts_calls = len(ports["audio"].tts_calls)
        rec = orch.handle_queue_call(now_ms=ts + 100)
        assert rec is not None
        assert rec.ticket_no == f"M{i + 1:03d}"
        assert rec.source == QueueSource.MANUAL
        log = ports["audit"].order[-1]
        _assert_queue_audio_accepted(log, rec.ticket_no, ports["audio"], prior_tts_calls)
        assert log.category == "queue_call"
        assert log.metadata["source"] == "manual"
        assert "staff_jiangan_01" in log.human_annotation

    assert ports["queue"].queue == []
    assert ports["queue"].fetch_next_call() is None

    queue_logs = [e for e in ports["audit"].order if e.category == "queue_call"]
    assert len(queue_logs) == 40
    assert ports["audit"].append_event(queue_logs[0]) is False
    pending_before = ports["audit"].pending_count()
    assert pending_before == 41

    ports["audit"].online = True
    assert ports["audit"].sync_pending() == pending_before
    assert ports["audit"].pending_count() == 0


def test_manual_queue_call_direct_injection_path_without_queue_pollution():
    orch, ports = build_scenario_orchestrator(SITE_8F_HALL, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    direct_rec = QueueCallRecord(
        ticket_no="D001",
        window_id="W03",
        source=QueueSource.MANUAL,
        operator_id="staff_direct_02",
        timestamp_ms=12_000,
    )
    prior_tts_calls = len(ports["audio"].tts_calls)
    rec = orch.handle_queue_call(now_ms=12_100, manual_call=direct_rec)
    assert rec is not None
    assert rec.ticket_no == "D001"
    assert rec.source == QueueSource.MANUAL
    assert ports["queue"].queue == []
    last_log = ports["audit"].order[-1]
    _assert_queue_audio_accepted(last_log, rec.ticket_no, ports["audio"], prior_tts_calls)
    assert last_log.category == "queue_call"
    assert last_log.metadata["source"] == "manual"
    assert "staff_direct_02" in last_log.human_annotation


def test_queue_audio_rejection_is_not_a_success(monkeypatch):
    orch, ports = build_scenario_orchestrator(SITE_8F_HALL, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed
    audio = ports["audio"]
    original = audio.play_tts

    def reject(text, trace_id, domain="wuhan_traffic"):
        original(text, trace_id, domain)
        return False, trace_id

    monkeypatch.setattr(audio, "play_tts", reject)
    record = QueueCallRecord(
        ticket_no="NEG001", window_id="W03", source=QueueSource.API, timestamp_ms=12_000
    )
    ports["queue"].queue.append(record)
    assert orch.handle_queue_call(now_ms=12_100) == record
    log = ports["audit"].order[-1]
    assert log.category == "queue_call"
    assert log.result == "AUDIO_FAIL"
    with pytest.raises(AssertionError, match="AUDIO_FAIL"):
        _assert_queue_audio_accepted(log, record.ticket_no, audio, 0)


def test_action_audio_sync_20_rounds_p95_within_500ms():
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, online_audit=False)
    assert orch.run_self_check(now_ms=5_000, operator_id="op_jh").passed is True

    jitter_schedule_ms = [
        20, 35, 45, 50, 60, 75, 80, 90, 100, 110,
        120, 130, 140, 150, 165, 180, 195, 210, 240, 310,
    ]
    clock_ticks: list[float] = []
    base = 100_000.0
    for j in jitter_schedule_ms:
        clock_ticks.append(base)
        clock_ticks.append(base + float(j))
        base += 1_000.0
    tick_iter = iter(clock_ticks)

    orch.executor = SyncActionAudioExecutor(
        motion_port=ports["motion"],
        audio_port=ports["audio"],
        polling_guard=orch.config.polling_guard,
        prefer_offline_audio=orch.config.prefer_offline_audio,
        monotonic_ms_fn=lambda: next(tick_iter),
    )

    observed_skews_ms: list[float] = []
    for i in range(20):
        # S02 替换前结算规则下，单次动作计划时长 6000ms + 最大注入抖动 310ms，按 7000ms 非重叠步进验证 20 轮完整作业
        now = 10_000 + i * 7_000
        phase = LampPhase.RED if i % 2 == 0 else LampPhase.GREEN
        ports["signal"].lamp = SignalLampState(phase=phase, timestamp_ms=now - 150)
        cmd = AuthorizedCommand(
            command_id=f"sync_cmd_{i + 1:02d}",
            operator_id="op_jh",
            target_phase=phase,
            issued_at_ms=now,
        )
        decision = orch.handle_traffic_publicity_step(now_ms=now, command=cmd)
        assert decision.executed is True
        assert decision.receipt is not None
        assert decision.receipt.motion_accepted is True
        assert decision.receipt.audio_accepted is True
        assert decision.receipt.audio_mode == "offline_media"
        assert decision.receipt.trace_id != ""
        observed_skews_ms.append(decision.receipt.start_skew_ms)

    assert len(ports["motion"].played) == 20
    assert len(ports["audio"].media_calls) == 20
    assert len(ports["audio"].tts_calls) == 0

    p95_ms = _calc_p95(observed_skews_ms)
    snap = orch.get_runtime_snapshot()
    assert p95_ms == 240.0
    assert p95_ms <= 500.0
    assert snap["metrics"]["sync_skew_samples"] == 20
    assert snap["metrics"]["sync_skew_p95_ms"] == p95_ms
    assert snap["metrics"]["sync_skew_p95_ms"] <= 500.0
    assert snap["metrics"]["worken_active_ms"] == 20 * 6_000


def test_5_manual_stops_and_estop_human_recovery_closed_loop():
    """5 次手动停止完整覆盖宣传手势播报（2 次）、巡逻导航（2 次）与叫号语音播报（1 次）。"""
    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP, online_audit=False)
    assert orch.run_self_check(now_ms=1_000, operator_id="op_jh").passed is True

    modes = ("publicity", "patrol", "queue_call", "patrol", "publicity")
    for idx, mode in enumerate(modes):
        now = 20_000 + idx * 5_000
        if mode == "publicity":
            ports["signal"].lamp = SignalLampState(
                phase=LampPhase.RED, timestamp_ms=now - 100
            )
            dec = orch.handle_traffic_publicity_step(now_ms=now)
            assert dec.executed is True
            assert orch.executor.active_trace_id is not None
        elif mode == "patrol":
            ok, task_id = orch.dispatch_patrol_waypoint(
                map_id=2, target_id=201 + idx, operator_id="op_jh", now_ms=now
            )
            assert ok is True
            assert orch.active_nav_task_id == task_id
        else:
            ports["queue"].submit_manual_call(
                ticket_no="STOP01",
                window_id="W01",
                operator_id="staff_jiangan_01",
                timestamp_ms=now,
            )
            called = orch.handle_queue_call(now_ms=now + 50)
            assert called is not None
            assert orch.scene == SceneMode.HALL_SERVICE
            assert orch.executor.active_trace_id is not None

        orch.stop_current_execution(
            operator_id="op_jh",
            now_ms=now + 300,
            reason=f"第 {idx + 1} 次人工手动停止验收（{mode}）",
        )
        assert orch.scene == SceneMode.PAUSED
        assert orch.executor.active_trace_id is None
        assert orch.active_nav_task_id is None
        assert ports["audit"].order[-1].category == "manual_stop"

        assert orch.confirm_recovery(
            operator_id="op_jh",
            note=f"第 {idx + 1} 次确认恢复待机",
            now_ms=now + 600,
        )
        assert orch.scene == SceneMode.IDLE

    manual_stop_logs = [e for e in ports["audit"].order if e.category == "manual_stop"]
    assert len(manual_stop_logs) == 5
    assert len(ports["motion"].resets) == 5
    assert ports["audio"].hal_stops == 5
    assert len(ports["audio"].stopped_traces) >= 3  # 2 次宣传 + 1 次叫号语音活跃 trace 中止
    assert len(ports["nav"].cancelled_tasks) == 2

    orch.trigger_estop(
        reason="一层门洞坡道测试演练急停", now_ms=60_000, operator_id="op_jh"
    )
    assert orch.scene == SceneMode.ESTOP
    assert orch.control_owner == ControlOwner.HUMAN
    with pytest.raises(RuntimeError):
        orch.handle_traffic_publicity_step(now_ms=60_200)

    assert orch.confirm_recovery("op_jh", "尝试提前恢复", now_ms=60_500) is False
    assert orch.scene == SceneMode.ESTOP

    ports["safety"].emergency = EmergencyState()
    assert (
        orch.confirm_recovery("op_jh", "现场确认安全并复位急停", now_ms=61_000) is True
    )
    assert orch.scene == SceneMode.IDLE
    assert orch.control_owner == ControlOwner.AUTO
