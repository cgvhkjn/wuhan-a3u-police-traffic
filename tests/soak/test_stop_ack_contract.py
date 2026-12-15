"""验收压测的停机回执必须是本次调用返回的布尔 True。仅用内存端口。"""

import json
from dataclasses import replace
from unittest.mock import patch

import pytest

from orchestrator import MissionOrchestrator
from tests.fakes.in_memory_ports import FakeAudioPort, FakeAuditLogPort, FakeMotionPort
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL
from tests.soak.soak_runner import SoakConfig, evaluate_soak_acceptance, run_soak_test


@pytest.fixture(params=[SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def config(request):
    return SoakConfig(site_config_path=request.param, duration_sec=120, track_memory=False)


@pytest.mark.parametrize("ack", ["UNCONFIRMED", 1, False, True], ids=["text", "int", "no", "yes"])
@pytest.mark.parametrize(
    "port,method,key,channel",
    [
        ("motion", "reset_motion", "motion_reset", "motion"),
        ("audio", "stop_hal_audio", "hal_audio_stopped", "audio_hal"),
        ("audio", "stop_tts", "tts_stopped", "audio_tts"),
    ],
)
def test_planned_stop_requires_literal_true(config, port, method, key, channel, ack):
    ports = {"audio": FakeAudioPort(), "motion": FakeMotionPort(), "audit": FakeAuditLogPort()}
    config = replace(
        config, inject_planned_faults=port == "motion", inject_manual_interventions=port == "audio"
    )
    with patch.object(ports[port], method, return_value=ack) as stop:
        result = run_soak_test(config, ports=ports)
    assert stop.called
    assert result.bound_port_types[port] == type(ports[port]).__name__
    if ack is True:
        assert result.run_status == "completed"
        assert not evaluate_soak_acceptance(result)
        return
    assert result.run_status == "aborted" and result.completed_cycles < result.total_cycles
    assert key in result.abort_reason
    assert result.shutdown_status["channels"][channel] == "failed"
    assert result.shutdown_status["all_stopped"] is False
    assert not any(row.category == "manual_recovery" for row in ports["audit"].order)
    assert evaluate_soak_acceptance(result)


@pytest.mark.parametrize("observer", [True, False], ids=["observed", "unpatchable"])
def test_interrupt_preserves_unconfirmed_channels(config, observer, tmp_path, monkeypatch):
    if not observer:
        monkeypatch.setattr("tests.soak.soak_runner._try_patch_observer", lambda *args: False)

    def interrupt(cycle, now_ms):
        raise KeyboardInterrupt

    ckpt = tmp_path / "interrupt.json"
    config = replace(
        config, duration_sec=300, checkpoint_path=ckpt,
        inject_planned_faults=False, inject_manual_interventions=False,
    )
    audio = FakeAudioPort()
    with (
        patch.object(audio, "stop_tts", return_value="UNCONFIRMED") as tts,
        patch.object(audio, "stop_hal_audio", return_value=1) as hal,
    ):
        summary = run_soak_test(config, ports={"audio": audio}, vision_feed_fn=interrupt)
    assert summary.run_status == "interrupted"
    assert tts.call_count == hal.call_count == 1
    receipt = summary.shutdown_status
    assert receipt["all_stopped"] is False
    assert receipt["channels"]["motion"] == "stopped"
    assert receipt["channels"]["audio_tts"] == receipt["channels"]["audio_hal"] == "failed"
    assert "未完全成功" in summary.abort_reason
    assert json.loads(ckpt.read_text(encoding="utf-8"))["shutdown_status"] == receipt
    assert any(v.startswith("shutdown_incomplete") for v in evaluate_soak_acceptance(summary))


def test_emergency_fallback_does_not_reuse_previous_success(config):
    # 第 10、20 周期的计划演练成功。第 30 周期中断，编排器在调用执行器之前抛错。
    def interrupt(cycle, now_ms):
        raise KeyboardInterrupt

    audio, motion = FakeAudioPort(), FakeMotionPort()
    with (
        patch.object(MissionOrchestrator, "stop_current_execution", side_effect=RuntimeError),
        patch.object(audio, "stop_tts", side_effect=[True, True, "UNCONFIRMED"]) as tts,
        patch.object(audio, "stop_hal_audio", side_effect=[True, True, 1]) as hal,
        patch.object(motion, "reset_motion", side_effect=[True, True, "UNKNOWN"]) as reset,
    ):
        result = run_soak_test(
            replace(config, duration_sec=300, inject_manual_interventions=False),
            ports={"audio": audio, "motion": motion}, vision_feed_fn=interrupt,
        )
    assert result.run_status == "interrupted"
    assert tts.call_count == hal.call_count == reset.call_count == 3
    assert result.shutdown_status["all_stopped"] is False
    for channel in ("audio_tts", "audio_hal", "motion"):
        assert result.shutdown_status["channels"][channel] == "failed"


def test_confirmed_retry_only_updates_shutdown_not_planned_stop(config):
    # 补停成功应如实记录，但不能把第一次未确认的演练改成通过。
    audio = FakeAudioPort()
    with patch.object(audio, "stop_tts", side_effect=["UNCONFIRMED", True]) as tts:
        result = run_soak_test(replace(config, inject_planned_faults=False), ports={"audio": audio})
    assert tts.call_count == 2 and tts.call_args_list[0] == tts.call_args_list[1]
    assert result.run_status == "aborted" and "tts_stopped" in result.abort_reason
    assert result.shutdown_status["all_stopped"] is True
    assert result.shutdown_status["channels"]["audio_tts"] == "stopped"
    assert evaluate_soak_acceptance(result)
