"""C09～C11。仅使用内存 RPC、临时合成素材和站点配置副本。"""

import hashlib
import json

import pytest

from adapters import (
    A3UAudioAdapter,
    AimDKRpcClient,
    HduSpeechClient,
    MotionUnconfirmedError,
    OfflineSpeechAdapter,
    RpcResponse,
    SimAudioAdapter,
    build_adapters_from_site_config,
)
from contracts.models import ApprovedActionUnit
from orchestrator import load_site_config
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL


def unit(key="custom"):
    return ApprovedActionUnit(
        action_id=key, name="仿真审核动作", duration_ms=5000, approved_by="测试审核员",
        motion_id=f"/agibot/data/resources/approved/{key}.mcap",
        tts_text="测试话术", offline_audio_file=f"{key}.pcm",
    )


def _client(calls):
    def rpc(method, url, payload, timeout):
        op = url.rsplit("/", 1)[-1]
        calls.append(op)
        if op == "PlayMediaFile":
            return RpcResponse(True, 200, {"is_success": True, "trace_id": payload["trace_id"]})
        return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})

    return AimDKRpcClient(transport=rpc)


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL])
def test_only_approved_pair_dispatches(site):
    cfg = load_site_config(site)
    a, b = unit(), unit("second")
    actions = {a.action_id: a, b.action_id: b}
    ports = build_adapters_from_site_config(cfg, approved_actions=actions)
    audio, motion = ports.audio_port, ports.motion_port
    actions.clear()
    original = a.motion_id
    a.motion_id = "/agibot/data/resources/not_approved.mcap"
    assert not audio.media_ready("traffic_red_publicity.pcm")
    assert audio.media_ready(a.offline_audio_file)
    assert not motion.play_motion(a.motion_id, 5000)
    assert audio.media_ready(b.offline_audio_file)
    assert not motion.play_motion(original, 5000)
    assert not audio.play_media_file(b.offline_audio_file, "second_test")[0]
    assert not motion.play_motion(original, 5000)
    assert not motion.played_history and not audio.media_history
    assert audio.media_ready(a.offline_audio_file)
    assert motion.play_motion(original, 5000)
    assert audio.play_media_file(a.offline_audio_file, "custom_test")[0]
    assert not audio.play_media_file(a.offline_audio_file, "custom_repeat")[0]
    assert len(motion.played_history) == len(audio.media_history) == 1


@pytest.mark.parametrize("field,value", [
    ("approved_by", ""), ("approved_by", "待确认"), ("approved_by", "tBd"),
    ("action_id", "other"), ("motion_id", "/agibot/data/resources/../x.mcap"),
    ("motion_id", "relative.mcap"), ("motion_id", "/agibot/data/resources/a.wav"),
    ("offline_audio_file", "../x.pcm"), ("offline_audio_file", "hall/answer.pcm"),
    ("offline_audio_file", "traffic_red_publicity.pcm"),
])
def test_invalid_approval_never_dispatches(field, value):
    cfg = load_site_config(SITE_1F_RAMP)
    calls = []
    with pytest.raises(ValueError):
        build_adapters_from_site_config(
            cfg, approved_actions={"custom": unit().model_copy(update={field: value})},
            rpc_client=_client(calls),
        )
    assert not calls


@pytest.mark.parametrize("duplicate", ["motion_id", "offline_audio_file"])
def test_ambiguous_table_rejected(duplicate):
    a, b = unit(), unit("second")
    setattr(b, duplicate, getattr(a, duplicate))
    with pytest.raises(ValueError):
        build_adapters_from_site_config(
            load_site_config(SITE_1F_RAMP), approved_actions={"custom": a, "second": b},
        )


def test_empty_table_cannot_restore_template():
    with pytest.raises(ValueError):
        build_adapters_from_site_config(load_site_config(SITE_1F_RAMP), approved_actions={})


@pytest.mark.parametrize("remote", [True, False])
def test_preserve_independent_hdu_mapping(tmp_path, remote):
    cfg = load_site_config(SITE_1F_RAMP)
    make = (lambda **kw: HduSpeechClient("127.0.0.1", 8123, **kw)) if remote else (
        lambda **kw: OfflineSpeechAdapter(tmp_path, **kw)
    )
    assets = make(action_audio={"custom": "different.pcm"})
    with pytest.raises(ValueError):
        build_adapters_from_site_config(
            cfg, approved_actions={"custom": unit()}, offline_speech_port=assets,
        )
    assert assets.hall.actions == {"custom": "different.pcm"}
    default = make()
    ports = build_adapters_from_site_config(
        cfg, approved_actions={"custom": unit()}, offline_speech_port=default,
    )
    assert ports.offline_speech_port.hall.actions == {"custom": "custom.pcm"}
    assert "custom" not in default.hall.actions


def _manifest(root, cfg, **changes):
    data = b"\x01\x00" * 1600
    (root / "custom.pcm").write_bytes(data)
    spec = {
        "inventory_version": "v1", "inventory_site": cfg.site_id,
        "reviewed_sha256": {"custom.pcm": hashlib.sha256(data).hexdigest()},
    }
    spec.update(changes)
    path = root / "approved.json"
    path.write_text(json.dumps(spec), encoding="utf-8")
    return path


def _load(path, cfg, **kwargs):
    return OfflineSpeechAdapter.from_manifest_file(
        path, site_config=cfg, root=path.parent, expected_version="v1",
        manifest_sha256=hashlib.sha256(path.read_bytes()).hexdigest(), **kwargs,
    )


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL])
def test_manifest_through_factory_and_rpc(tmp_path, site):
    cfg = load_site_config(site)
    cfg.mode = "hardware"
    calls = []
    assets = _load(_manifest(tmp_path, cfg), cfg)
    ports = build_adapters_from_site_config(
        cfg, rpc_client=_client(calls), approved_actions={"custom": unit()},
        offline_speech_port=assets,
    )
    for attempt in range(2):
        assert ports.audio_port.media_ready("custom.pcm")
        assert ports.motion_port.play_motion(unit().motion_id, 5000)
        if attempt:
            (tmp_path / "custom.pcm").write_bytes(bytes(3200))
        accepted, _ = ports.audio_port.play_media_file("custom.pcm", f"custom_{attempt}")
        assert accepted is (not attempt)
    assert calls == ["SendMotionCommand", "PlayMediaFile", "SendMotionCommand"]
    assert not ports.audio_port.media_ready("custom.pcm")


@pytest.mark.parametrize("change", [
    {"inventory_site": "elsewhere"}, {"inventory_version": "v2"},
    {"reviewed_sha256": {}}, {"reviewed_sha256": {"custom.pcm": "0" * 64}},
    {"reviewed_sha256": {"../other.pcm": "1" * 64}}, {"reviewed_sha256": []},
    {"reviewed_sha256": {"custom.pcm": "zz"}}, {"simulation_only": True},
])
def test_manifest_rejects_bad_inventory(tmp_path, change):
    cfg = load_site_config(SITE_1F_RAMP)
    with pytest.raises(ValueError):
        _load(_manifest(tmp_path, cfg, **change), cfg)


def test_untrusted_or_ambiguous_manifest(tmp_path):
    cfg = load_site_config(SITE_1F_RAMP)
    path = _manifest(tmp_path, cfg)
    with pytest.raises(ValueError):
        OfflineSpeechAdapter.from_manifest_file(
            path, site_config=cfg, root=tmp_path, expected_version="v1", manifest_sha256="0" * 64,
        )
    text = path.read_text(encoding="utf-8")
    path.write_text('{"inventory_version":"v0",' + text[1:], encoding="utf-8")
    with pytest.raises(ValueError):
        _load(path, cfg)


@pytest.mark.parametrize("enabled", [True, False])
def test_public_tts_online_matches_dispatch(enabled):
    calls = []
    real = A3UAudioAdapter(tts_online=enabled, rpc_client=_client(calls))
    sim = SimAudioAdapter(tts_online=enabled)
    assert real.tts_online is sim.tts_online is enabled
    with pytest.raises(AttributeError):
        real.tts_online = not enabled
    if not enabled:
        assert not real.play_tts("测试", "trace")[0]
        assert not sim.play_tts("测试", "trace")[0]
        assert not calls and not sim.tts_history
    sim.tts_online = not enabled
    assert sim.play_tts("测试", "trace")[0] is (not enabled)


def _pair(cfg, tmp_path, calls, reply=None, *, explicit=True):
    """工厂装配不变，硬件只用合成素材与内存传输。"""
    a = unit()
    name = a.offline_audio_file if explicit else "traffic_red_publicity.pcm"
    (tmp_path / name).write_bytes(bytes(64))

    def rpc(method, url, payload, timeout):
        op = url.rsplit("/", 1)[-1]
        calls.append(op)
        if op == "SendMotionCommand" and not payload["cmd_reset"] and reply is not None:
            if isinstance(reply, Exception):
                raise reply
            return reply
        if op == "PlayMediaFile":
            return RpcResponse(True, 200, {"is_success": True, "trace_id": payload["trace_id"]})
        return RpcResponse(True, 200, {"state": "CommonState_SUCCESS"})

    return build_adapters_from_site_config(
        cfg, rpc_client=AimDKRpcClient(transport=rpc),
        approved_actions={a.action_id: a} if explicit else None,
        offline_speech_port=OfflineSpeechAdapter(tmp_path, simulation_only=True),
    )


@pytest.mark.parametrize("explicit", [True, False])
@pytest.mark.parametrize("reply", [
    TimeoutError(), RpcResponse(False, 0, error="timeout"), RpcResponse(True, 200, {}),
    RpcResponse(True, 500, {"state": "CommonState_SUCCESS"}),
])
def test_unknown_motion_cannot_leave_playback_grant(tmp_path, explicit, reply):
    cfg = load_site_config(SITE_1F_RAMP)
    cfg.mode = "hardware"
    calls = []
    ports = _pair(cfg, tmp_path, calls, reply, explicit=explicit)
    motion, audio = ports.motion_port, ports.audio_port
    template = "/agibot/data/resources/default/motion/stop_gesture.mcap"
    path = unit().motion_id if explicit else template
    name = "custom.pcm" if explicit else "traffic_red_publicity.pcm"
    key = "custom" if explicit else "traffic_stop_publicity"
    assert audio.media_ready(name)
    with pytest.raises(MotionUnconfirmedError):
        motion.play_motion(path, 5000 if explicit else 6000)
    assert motion.pending_motion_id == path
    assert not audio.play_media_file(name, key + "_again")[0]
    assert not audio.action_media_ready(key, name)
    assert calls == ["SendMotionCommand"]
    assert motion.reset_motion("other")
    assert not audio.action_media_ready(key, name)
    assert motion.reset_motion(path)
    assert not audio.play_media_file(name, key + "_stale")[0]
    assert not motion.play_motion(path, 5000 if explicit else 6000)
    assert calls == ["SendMotionCommand"] * 3


@pytest.mark.parametrize("mode", ["hardware", "simulation"])
@pytest.mark.parametrize("ms,reset", [
    (60000, True), (4999, True), (5000.0, True), (5000, False), (0, True), (None, True),
])
def test_explicit_approval_checks_duration_and_reset(tmp_path, mode, ms, reset):
    cfg = load_site_config(SITE_8F_HALL)
    cfg.mode = mode
    calls = []
    ports = _pair(cfg, tmp_path, calls)
    motion, audio = ports.motion_port, ports.audio_port
    a = unit()
    assert audio.media_ready(a.offline_audio_file)
    assert not motion.play_motion(a.motion_id, ms, auto_reset=reset)
    assert not motion.play_motion(a.motion_id, a.duration_ms)  # 失败已消费本次预检
    assert not audio.play_media_file(a.offline_audio_file, "custom_stale")[0]
    assert not calls
    if mode == "simulation":
        assert not motion.played_history and not audio.media_history
    assert audio.media_ready(a.offline_audio_file)
    assert motion.play_motion(a.motion_id, a.duration_ms)
    assert audio.play_media_file(a.offline_audio_file, "custom_ok")[0]


@pytest.mark.parametrize("mode", ["hardware", "simulation"])
@pytest.mark.parametrize("change", [
    {"action_id": "different"}, {"duration_ms": 60000}, {"tts_text": "其他话术"},
    {"offline_audio_file": "other.pcm"}, {"motion_id": "/agibot/data/resources/x.mcap"},
    {"approved_by": "待确认"},
])
def test_full_unit_check_uses_snapshot_before_dispatch(mode, change):
    cfg = load_site_config(SITE_1F_RAMP)
    cfg.mode = mode
    original = unit()
    motion = build_adapters_from_site_config(
        cfg, approved_actions={"custom": original}, rpc_client=_client([]),
    ).motion_port
    assert motion.matches_action(original)
    for key, value in change.items():
        setattr(original, key, value)
    assert not motion.matches_action(original)
    assert motion.matches_action(unit())


@pytest.mark.parametrize("duration", [0, 60001, True, 5000.0])
def test_invalid_approved_duration_rejected(duration):
    bad = unit().model_copy(update={"duration_ms": duration})
    with pytest.raises(ValueError):
        build_adapters_from_site_config(
            load_site_config(SITE_1F_RAMP), approved_actions={"custom": bad},
        )


@pytest.mark.parametrize("mode", ["hardware", "simulation"])
def test_cancel_after_preflight_consumes_the_grant(tmp_path, mode, monkeypatch):
    cfg = load_site_config(SITE_1F_RAMP)
    cfg.mode = mode
    calls = []
    ports = _pair(cfg, tmp_path, calls)
    motion, audio = ports.motion_port, ports.audio_port
    original = motion._media_guard
    cancelled = False

    def interrupt(path):
        nonlocal cancelled
        assert original(path)
        cancelled = True
        return True

    monkeypatch.setattr(motion, "_media_guard", interrupt)
    assert audio.media_ready("custom.pcm")
    with motion.cancel_scope(lambda: cancelled):
        assert not motion.play_motion(unit().motion_id, 5000)
    assert not audio.play_media_file("custom.pcm", "custom_late")[0]
    assert not calls


@pytest.mark.parametrize("mode", ["hardware", "simulation"])
def test_reset_expires_previous_action_grant(tmp_path, mode):
    cfg = load_site_config(SITE_1F_RAMP)
    cfg.mode = mode
    calls = []
    ports = _pair(cfg, tmp_path, calls)
    motion, audio = ports.motion_port, ports.audio_port
    assert audio.media_ready("custom.pcm")
    assert motion.play_motion(unit().motion_id, 5000)
    assert motion.reset_motion(unit().motion_id)
    assert not audio.play_media_file("custom.pcm", "custom_late")[0]
    assert "PlayMediaFile" not in calls


def test_inflight_cancel_preserves_receipt_without_grant(tmp_path, monkeypatch):
    cfg = load_site_config(SITE_1F_RAMP)
    cfg.mode = "hardware"
    calls = []
    ports = _pair(cfg, tmp_path, calls)
    motion, audio = ports.motion_port, ports.audio_port
    send = motion._client._transport
    cancelled = False

    def cancel_during_send(*args):
        nonlocal cancelled
        cancelled = True
        return send(*args)

    monkeypatch.setattr(motion._client, "_transport", cancel_during_send)
    assert audio.media_ready("custom.pcm")
    with motion.cancel_scope(lambda: cancelled):
        assert motion.play_motion(unit().motion_id, 5000)
    assert motion.last_motion_id == unit().motion_id
    assert not audio.play_media_file("custom.pcm", "custom_late")[0]
    assert calls == ["SendMotionCommand"]
