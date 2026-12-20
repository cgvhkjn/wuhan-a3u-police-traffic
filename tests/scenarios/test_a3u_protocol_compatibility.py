"""AimDK A3 Ultra v3.3 §7.1/7.2/7.7/7.9/7.10。只给真实适配器注入内存传输。"""

from unittest.mock import Mock

import pytest

from adapters import (
    A3UAudioAdapter,
    A3UMotionAdapter,
    A3UNavAdapter,
    A3USafetyAdapter,
    AimDKRpcClient,
    RpcResponse,
)
from contracts.models import NavTaskState, TTSStatus

MOTION = "/agibot/data/resources/default/motion/qa/fixture.mcap"
SEND = "http://10.42.10.12:56444/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand"
MC = "http://10.42.10.12:56322/rpc/aimdk.protocol.MotionControlActionService/GetAction"
TTS = "http://10.42.10.10:59301/rpc/aimdk.protocol.TTSService/"
PNC = "http://10.42.10.11:53176/rpc/aimdk.protocol.PncService/"
TASK = "9820900024371944166"  # 大于有符号 int64 上限
OK = "CommonState_SUCCESS"


class Wire:
    """按调用顺序回放。即使适配器吞掉异常，多发、少发和错端点仍会暴露。"""

    def __init__(self, *replies):
        self.calls = []
        self.replies = iter(replies)
        self.client = AimDKRpcClient(transport=self)

    def __call__(self, method, url, payload, timeout):
        self.calls.append((method, url, dict(payload)))
        item = next(self.replies)
        if isinstance(item, RpcResponse):
            return item
        return RpcResponse(True, 200, item)


@pytest.mark.parametrize(
    "mode,ready",
    [
        ("MotionControlAction_MOTION", True),
        ("MotionControlAction_PASSIVE", False),
        ("", False),
        (None, False),
    ],
)
def test_motion_mode_requires_actual_get_action(mode, ready):
    wire = Wire({"info": {"current_action": mode}})
    motion = A3UMotionAdapter(rpc_client=wire.client, require_motion_mode_for_health=True)
    assert motion.health_check() is ready
    assert wire.calls == [("POST", MC, {})]


def test_motion_play_pause_and_reset_are_distinct():
    wire = Wire(*[{"state": OK} for _ in range(3)])
    motion = A3UMotionAdapter(rpc_client=wire.client)
    assert motion.play_motion(MOTION, 6000, auto_reset=True) is True
    assert motion.pause_motion(MOTION) is True
    assert motion.reset_motion(MOTION) is True
    assert motion.last_motion_id == ""
    assert wire.calls == [
        (
            "POST",
            SEND,
            {
                "motion_id": MOTION,
                "duration_ms": duration,
                "cmd_end": end,
                "cmd_pause": pause,
                "cmd_reset": reset,
                "cmd_repeat": False,
            },
        )
        for duration, end, pause, reset in (
            (6000, True, False, False),
            (0, False, True, False),
            (0, False, False, True),
        )
    ]


def _assert_explicit_rejection(state):
    wire = Wire({"state": state}, {"state": OK})
    motion = A3UMotionAdapter(rpc_client=wire.client)
    assert motion.play_motion(MOTION, 6000) is False
    assert motion.last_motion_id == ""
    assert len(wire.calls) == 1 and wire.calls[0][:2] == ("POST", SEND)
    assert wire.calls[0][2]["motion_id"] == MOTION
    # 由调用方明确发起下一次请求，验证拒绝后没有错误锁定或暗中重发。
    assert motion.play_motion(MOTION, 6000) is True
    assert motion.last_motion_id == MOTION
    assert wire.calls == [wire.calls[0]] * 2


def test_documented_motion_failure_is_explicit_rejection():
    # §7.10.2 明确失败与无回执不同。不得把 FAILURE 当作未知提交锁死。
    _assert_explicit_rejection("CommonState_FAILURE")


def test_legacy_motion_failed_still_rejects():
    # 项目当前兼容拼写，不能代替手册的 FAILURE。
    _assert_explicit_rejection("CommonState_FAILED")


@pytest.mark.parametrize(
    "reply",
    [
        RpcResponse(False, 504),
        {},
        {"state": "garbled"},
        pytest.param(RpcResponse(True, 503, {"state": OK}), id="http-error-with-success"),
        pytest.param(
            RpcResponse(False, 504, {"state": "CommonState_FAILURE"}), id="timeout-with-failure"
        ),
        pytest.param(
            RpcResponse(True, 200, {"state": OK}, error="incomplete"), id="error-with-success"
        ),
    ],
)
def test_unknown_motion_is_not_an_explicit_rejection(reply):
    wire = Wire(reply, {"state": OK})
    motion = A3UMotionAdapter(rpc_client=wire.client)
    # 未确认必须向编排报告异常。检查待核目标与实际重发次数，不能仅看异常类型。
    with pytest.raises(RuntimeError):
        motion.play_motion(MOTION, 6000)
    assert motion.pending_motion_id == MOTION and motion.last_motion_id == ""
    with pytest.raises(RuntimeError):
        motion.play_motion(MOTION, 6000)
    assert len(wire.calls) == 1 and wire.calls[0][:2] == ("POST", SEND)
    assert motion.pending_motion_id == MOTION
    assert motion.reset_motion(MOTION) is True
    assert len(wire.calls) == 2 and wire.calls[-1][:2] == ("POST", SEND)
    assert wire.calls[-1][2]["cmd_reset"] is True
    assert wire.calls[-1][2]["motion_id"] == MOTION
    assert motion.pending_motion_id == ""


def test_only_successful_reset_of_pending_motion_unlocks_playback():
    other = MOTION.replace("fixture.mcap", "other.mcap")
    wire = Wire(
        RpcResponse(False, 504),
        {"state": OK},
        {"state": "CommonState_FAILURE"},
        {"state": OK},
        {"state": OK},
    )
    motion = A3UMotionAdapter(rpc_client=wire.client)
    with pytest.raises(RuntimeError):
        motion.play_motion(MOTION, 6000)
    for target, expected in [(other, True), (MOTION, False)]:
        assert motion.reset_motion(target) is expected
        assert motion.pending_motion_id == MOTION
        with pytest.raises(RuntimeError):
            motion.play_motion(other, 6000)
    assert motion.reset_motion(MOTION) is True
    assert motion.pending_motion_id == ""
    assert motion.play_motion(other, 6000) is True
    assert motion.last_motion_id == other
    assert [(method, url, p["motion_id"], p["cmd_reset"]) for method, url, p in wire.calls] == [
        ("POST", SEND, MOTION, False),
        ("POST", SEND, other, True),
        ("POST", SEND, MOTION, True),
        ("POST", SEND, MOTION, True),
        ("POST", SEND, other, False),
    ]


@pytest.mark.parametrize("flag", ["is_sucess", "is_success"])
def test_offline_media_wire_format_and_nested_status(flag):
    wire = Wire(
        {flag: True, "trace_id": "qa-1"},
        {"tts_status": {"trace_id": "", "tts_status": "TTSStatusType_Playing"}},
        {},
    )
    verify = Mock(return_value=True)
    audio = A3UAudioAdapter(rpc_client=wire.client, media_ready=verify, tts_online=False)
    assert audio.play_media_file("wake.pcm", "qa-1") == (True, "qa-1")
    verify.assert_called_with("wake.pcm")
    assert audio.get_audio_status("qa-1") is TTSStatus.PLAYING
    assert audio.stop_tts("qa-1") is True
    assert wire.calls == [
        (
            "POST",
            TTS + "PlayMediaFile",
            {
                "file_name": "wake.pcm",
                "trace_id": "qa-1",
                "domain": "wuhan_traffic",
                "is_interrupted": True,
                "priority_level": "INTERACTION_L6",
            },
        ),
        ("POST", TTS + "GetAudioStatus", {"trace_id": "qa-1"}),
        ("POST", TTS + "StopTTSTraceId", {"trace_id": "qa-1"}),
    ]


def test_online_response_suffix_used_for_status_and_stop():
    wire = Wire(
        {"is_sucess": True, "trace_id": "qa-2_server"},
        {"tts_status": {"tts_status": "TTSStatusType_End"}},
        {},
    )
    audio = A3UAudioAdapter(rpc_client=wire.client, tts_online=True)
    accepted, actual = audio.play_tts("离线合成测试", "qa-2")
    assert accepted is True and actual == "qa-2_server"
    assert audio.get_audio_status(actual) is TTSStatus.END
    assert audio.stop_tts(actual) is True
    assert wire.calls[0][:2] == ("POST", TTS + "PlayTTS")
    assert wire.calls[0][2]["trace_id"] == "qa-2"
    assert wire.calls[1:] == [
        ("POST", TTS + route, {"trace_id": "qa-2_server"})
        for route in ("GetAudioStatus", "StopTTSTraceId")
    ]


@pytest.mark.parametrize("ready", [False, None, 1, "true"])
def test_missing_or_unverified_file_cannot_rely_on_priority_ack(ready):
    wire = Wire({"is_sucess": True, "trace_id": "qa-3"})
    audio = A3UAudioAdapter(rpc_client=wire.client, media_ready=lambda _: ready, tts_online=False)
    assert audio.play_media_file("absent.pcm", "qa-3")[0] is False
    assert not wire.calls


@pytest.mark.parametrize(
    "reply",
    [
        {"is_sucess": True},
        {"is_sucess": 1, "trace_id": "qa-4"},
        {"is_sucess": True, "is_success": False, "trace_id": "qa-4"},
        {"is_sucess": True, "trace_id": " "},
    ],
)
def test_ambiguous_online_receipt_cannot_trigger_duplicate_offline_audio(reply):
    wire = Wire(reply, {"is_sucess": True, "trace_id": "qa-4"})
    audio = A3UAudioAdapter(rpc_client=wire.client, media_ready=lambda _: True, tts_online=True)
    assert audio.play_tts("测试", "qa-4")[0] is False
    assert audio.play_media_file("wake.pcm", "qa-4")[0] is False
    assert len(wire.calls) == 1 and wire.calls[0][1] == TTS + "PlayTTS"


def test_goal_and_controls_round_trip_unsigned_id_without_precision_loss():
    ack = {"task_id": TASK, "state": OK}
    wire = Wire(ack, {"task_id": TASK, "state": "PncServiceState_RUNNING"}, ack, ack, ack)
    nav = A3UNavAdapter(rpc_client=wire.client)
    assert nav.navigate_to_goal(2, 201) == (True, TASK)
    assert nav.get_task_state(TASK) is NavTaskState.RUNNING
    assert nav.pause_task(TASK) is True
    assert nav.resume_task(TASK) is True
    assert nav.cancel_task(TASK) is True
    assert nav.last_task_id == ""
    assert wire.calls[0] == (
        "POST",
        PNC + "PlanningNaviToGoal",
        {"task_id": 0, "map_id": 2, "target_id": 201, "guide_line_id": 0, "ackerman_mode": False},
    )
    assert wire.calls[1:] == [
        ("POST", PNC + route, {"task_id": int(TASK)})
        for route in ("ActionGetState", "ActionPause", "ActionResume", "ActionCancel")
    ]


@pytest.mark.parametrize("raw", ["0", "", None, True, -1, "１２３", str(2**64)])
def test_unusable_task_id_never_confirms_submission(raw):
    wire = Wire({"task_id": raw, "state": OK})
    nav = A3UNavAdapter(rpc_client=wire.client)
    assert nav.navigate_to_goal(2, 201) == (True, "")
    assert nav.last_task_id == "" and len(wire.calls) == 1


@pytest.mark.parametrize("channel", ["audio", "navigation"])
def test_status_polling_guard_is_shared_across_tasks(channel):
    clock = [0.0]
    if channel == "navigation":
        wire = Wire(*[{"task_id": key, "state": "PncServiceState_RUNNING"} for key in ("1", "2")])
        poll = A3UNavAdapter(rpc_client=wire.client, monotonic_fn=lambda: clock[0]).get_task_state
        route = PNC + "ActionGetState"
    else:
        wire = Wire(*[{"tts_status": "TTSStatusType_Playing"} for _ in range(2)])
        poll = A3UAudioAdapter(
            rpc_client=wire.client, monotonic_fn=lambda: clock[0]
        ).get_audio_status
        route = TTS + "GetAudioStatus"
    poll("1")
    clock[0] = 1.249
    poll("2")
    assert len(wire.calls) == 1
    clock[0] = 1.250
    poll("2")
    assert [c[1] for c in wire.calls] == [route, route]


STOP_FIELDS = ("wired_emergency_stop", "wireless_emergency_stop", "software_emergency_stop")
ALARM_GROUPS = {
    "tof": (
        "front_left_tof_alarm",
        "front_right_tof_alarm",
        "right_front_tof_alarm",
        "right_back_tof_alarm",
        "back_tof_alarm",
        "left_back_tof_alarm",
        "left_front_tof_alarm",
    ),
    "sensor": (
        "left_front_sensor_alarm",
        "right_front_sensor_alarm",
        "left_sensor_alarm",
        "right_sensor_alarm",
        "left_back_sensor_alarm",
        "right_back_sensor_alarm",
    ),
    "limit": ("lift_upper_limit_alarm", "lift_lower_limit_alarm", "tray_limit_alarm"),
}


def emergency_frame(*active):
    data = dict.fromkeys(STOP_FIELDS, False)
    for fields in ALARM_GROUPS.values():
        data.update(dict.fromkeys(fields, False))
    assert set(active) <= data.keys()
    data.update(dict.fromkeys(active, True))
    return {"data": {**data, "reason": "Reason_UNDEFINED"}}


@pytest.mark.parametrize("active", STOP_FIELDS)
def test_emergency_frame_preserves_individual_stop_channel(active):
    wire = Wire()
    safety = A3USafetyAdapter(rpc_client=wire.client)
    decoded = safety.update_ros_emergency_payload(emergency_frame(active))
    assert decoded.is_triggered is True
    assert [field for field in STOP_FIELDS if getattr(decoded, field)] == [active]
    assert not wire.calls


@pytest.mark.parametrize("bad", [None, 0, "false"], ids=["missing", "integer", "string"])
def test_invalid_clear_frame_cannot_erase_wired_stop(bad):
    wire = Wire()
    safety = A3USafetyAdapter(rpc_client=wire.client, monotonic_fn=lambda: 0.0)
    safety.update_ros_emergency_payload(emergency_frame("wired_emergency_stop"))
    clear = emergency_frame()
    if bad is None:
        del clear["data"]["wired_emergency_stop"]
    else:
        clear["data"]["wired_emergency_stop"] = bad
    with pytest.raises(ValueError):
        safety.update_ros_emergency_payload(clear)
    observed = safety.get_emergency_state()
    assert observed.wired_emergency_stop is True and observed.is_triggered is True
    assert not wire.calls


@pytest.mark.parametrize("group", ALARM_GROUPS)
def test_ancillary_alarm_channels_remain_observable(group):
    # 同一接收端连续回放。只核对原始解码，告警联动由适配、编排和现场共同确认。
    wire = Wire()
    safety = A3USafetyAdapter(rpc_client=wire.client)
    fields = ALARM_GROUPS[group]
    channels = set(STOP_FIELDS).union(*ALARM_GROUPS.values())
    missing = set()
    incorrect = []
    frames = [(key,) for key in fields] + [(), (*fields, "wired_emergency_stop")]
    for active in frames:
        decoded = safety.update_ros_emergency_payload(emergency_frame(*active))
        values = decoded.model_dump()
        # 缺失按当前分组归责，已解码的其他组也不能被串扰。
        missing.update({*fields, *STOP_FIELDS} - values.keys())
        for key in values.keys() & channels:
            if values[key] is not (key in active):
                incorrect.append((active, key, values[key]))
        if "wired_emergency_stop" in active:
            assert decoded.is_triggered is True
    assert not wire.calls
    assert not missing and not incorrect, (
        f"{group} 缺失通道={sorted(missing)} 错位或残留(输入, 字段, 实际值)={incorrect}"
    )


def test_hds_guard_does_not_poll_early():
    wire = Wire({"data": {"alerts": []}}, {"data": {"alerts": []}})
    clock = [0.0]
    safety = A3USafetyAdapter(rpc_client=wire.client, monotonic_fn=lambda: clock[0])
    for instant, expected in [(0, 1), (4.999, 1), (5.0, 2)]:
        clock[0] = instant
        safety.get_active_alerts()
        assert len(wire.calls) == expected
    assert (
        wire.calls
        == [("POST", "http://10.42.10.12:50587/rpc/aimdk.protocol.HDSService/GetAlertList", {})] * 2
    )
