"""P1-05 联合复验。要求 #43 动作补偿契约，内存端口不连接设备。"""

from unittest.mock import patch

from tests.scenarios.helpers import SITE_1F_RAMP


def test_shutdown_retries_active_motion_after_failed_compensation():
    """动作补偿未确认且无音频追踪号时，HAL 异常不得阻断点名复位与撤航。"""
    from tests.scenarios.helpers import build_scenario_orchestrator
    from tests.soak.soak_runner import _safe_emergency_shutdown

    orch, ports = build_scenario_orchestrator(SITE_1F_RAMP)
    assert orch.run_self_check(9000, "qa").passed
    ok, nav_id = orch.dispatch_patrol_waypoint(
        map_id=2, target_id=201, operator_id="qa", now_ms=9500
    )
    assert ok and nav_id
    audio, motion = ports["audio"], ports["motion"]
    with (
        patch.object(audio, "play_media_file", return_value=(False, "DENIED")),
        patch.object(motion, "reset_motion", return_value=False) as reset,
    ):
        assert not orch.handle_traffic_publicity_step(10100).executed
    mid = motion.played[-1][0]
    reset.assert_called_once_with(mid)
    assert orch.executor.active_motion_id == mid and orch.executor.active_trace_id is None
    assert ports["audit"].order[-1].metadata["compensation_reset_ok"] is False
    assert ports["audit"].order[-1].result == "STOP_INCOMPLETE"
    with patch.object(audio, "stop_hal_audio", side_effect=TimeoutError()) as hal:
        result = _safe_emergency_shutdown(orch, ports, 10200, "qa").to_dict()
    hal.assert_called_once()
    assert motion.resets == [mid]
    assert nav_id in ports["nav"].cancelled_tasks and not ports["nav"].active_tasks
    assert result["channels"]["audio_hal"] == "failed" and not result["all_stopped"]
    assert result["channels"]["motion"] == result["channels"]["nav"] == "stopped"
