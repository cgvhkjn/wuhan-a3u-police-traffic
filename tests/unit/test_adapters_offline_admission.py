"""离线装配、逐文件预检、问答跨站隔离和交付清单核对。只用模拟 RPC 与回环。"""

import threading
import wave
from unittest.mock import Mock, patch

import pytest

from adapters import (
    A3UAudioAdapter,
    AimDKRpcClient,
    HduSpeechClient,
    OfflineSpeechAdapter,
    RpcResponse,
    build_adapters_from_site_config,
    check_hall_inventory,
    create_hdu_server,
)
from contracts.models import HallQueryRequest, HallQueryResult, QueueCallRecord, QueueSource
from orchestrator import build_orchestrator_from_files, load_site_config
from tests.fakes.in_memory_ports import FakeAuditLogPort, FakeHallKnowledgePort
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    SITE_8F_HALL,
    TIMING_PLANS_YAML,
)

SITES = [SITE_1F_RAMP, SITE_8F_HALL]
GUIDE = "KB_GUIDE_W03"
OLD = "hall/KB_GUIDE_W03.pcm"
RED = "traffic_red_publicity.pcm"


def _config(site, hardware=True):
    cfg = load_site_config(site)
    if hardware:
        cfg.mode = "hardware"
    return cfg


def _rpc(calls):
    """固定服务健康回执，音频素材是否就绪由另一条通道独立判断。"""
    def transport(method, url, payload, timeout):
        op = url.rsplit("/", 1)[-1]
        calls.append(op)
        replies = {
            "GetAction": {"info": {"current_action": "MotionControlAction_MOTION"}},
            "GetAudioStatus": {"tts_status": {"tts_status": "TTSStatusType_NOTInQue"}},
            "ActionGetState": {"task_id": "0", "state": "PncServiceState_IDLE"},
            "GetAlertList": {"data": {"alerts": []}},
            "PlayMediaFile": {"is_sucess": True, "trace_id": payload.get("trace_id")},
            "SendMotionCommand": {"state": "CommonState_SUCCESS"},
        }
        return RpcResponse(op in replies, 200 if op in replies else 404, replies.get(op, {}))

    return AimDKRpcClient(transport=transport)


def _orch(site, bundle, audit, **ports):
    with patch("orchestrator.runtime.load_site_config", return_value=_config(site)):
        return build_orchestrator_from_files(
            site, APPROVED_ACTIONS_YAML, TIMING_PLANS_YAML, audit_port=audit,
            **bundle.as_orchestrator_kwargs(), **ports,
        )


@pytest.mark.parametrize("site", SITES)
def test_offline_hardware_without_assets_fails_self_check(site):
    """两站服务均在线时缺资产核验能力仍须锁定，业务不得发出动作或播报。"""
    calls = []
    bundle = build_adapters_from_site_config(_config(site), rpc_client=_rpc(calls))
    orch = _orch(site, bundle, FakeAuditLogPort())
    report = orch.run_self_check(10000, "op")
    assert not report.passed and not report.checks["audio"]
    with pytest.raises(RuntimeError):
        orch.handle_traffic_publicity_step(10100)
    assert not {"SendMotionCommand", "PlayMediaFile", "PlayTTS"}.intersection(calls)


@pytest.mark.parametrize("site", SITES)
def test_live_preflight_and_final_recheck(tmp_path, site):
    """服务健康时仍逐文件核对。预检不派发，播放前删除或清空文件仍会被拒绝。"""
    calls = []
    assets = OfflineSpeechAdapter(tmp_path, synthesize=lambda _: bytes(16))
    bundle = build_adapters_from_site_config(
        _config(site), rpc_client=_rpc(calls), offline_speech_port=assets
    )
    audio = bundle.audio_port
    assert _orch(site, bundle, FakeAuditLogPort()).run_self_check(10000, "op").passed
    calls.clear()
    assert not audio.media_ready(RED)
    (tmp_path / RED).write_bytes(bytes(32))
    assert audio.media_ready(RED)
    assert not audio.media_ready("../" + RED)
    (tmp_path / RED).write_bytes(b"")
    assert not audio.play_media_file(RED, "req")[0]
    assert not calls
    (tmp_path / RED).write_bytes(bytes(32))
    assert audio.play_media_file(RED, "req") == (True, "req")
    assert calls == ["PlayMediaFile"]


def test_online_and_uncertain_checks():
    """在线优先允许没有资产端口；非布尔真、异常和超时均不能作为文件就绪证据。"""
    cfg = _config(SITE_1F_RAMP)
    cfg.network_mode = "online_lan"
    cfg.prefer_offline_audio = False
    calls = []
    audio = build_adapters_from_site_config(cfg, rpc_client=_rpc(calls)).audio_port
    assert audio.health_check() and not audio.media_ready(RED)
    check = Mock(side_effect=[1, "true", TimeoutError(), True])
    audio = A3UAudioAdapter(rpc_client=_rpc(calls), media_ready=check)
    assert [audio.media_ready(RED) for _ in range(4)] == [False, False, False, True]
    assert calls == ["GetAudioStatus"]


def _answer(doc, name=""):
    return HallQueryResult(
        answer_text="窗口导览", confidence=1, matched_doc_ids=[doc], offline_audio_file=name
    )


@pytest.mark.parametrize("hardware", [False, True])
def test_site_switch_rejects_stale_files_and_explicit_paths(tmp_path, hardware):
    """保留 8F 录音，切到 1F 再切回。不同装配不能相互污染。"""
    (tmp_path / "hall").mkdir()
    for name in [OLD, "hall/shared.pcm", "legacy.pcm"]:
        (tmp_path / name).write_bytes(bytes(16))
    calls = []
    source = OfflineSpeechAdapter(tmp_path)
    eight = _config(SITE_8F_HALL, hardware)
    eight.hall_doc_audio_map = {GUIDE: OLD, "D": "hall/shared.pcm"}
    one = _config(SITE_1F_RAMP, hardware)
    one.hall_doc_audio_map = {"D": "hall/shared.pcm"}

    def bind(cfg):
        return build_adapters_from_site_config(
            cfg, rpc_client=_rpc(calls), offline_speech_port=source
        )

    original = bind(eight)
    assert original.offline_speech_port.resolve_hall_answer_audio(_answer(GUIDE)) == OLD
    current = bind(one)
    assert not current.offline_speech_port.resolve_hall_answer_audio(_answer(GUIDE))
    assert not current.offline_speech_port.resolve_hall_answer_audio(_answer("D", OLD))
    assert not current.audio_port.media_ready(OLD)
    for name in (OLD, "legacy.pcm"):
        assert not current.audio_port.play_media_file(name, "hall_qa_stale")[0]
    assert not calls
    assert current.audio_port.play_media_file("hall/shared.pcm", "hall_qa_current")[0]
    assert bind(eight).audio_port.play_media_file(OLD, "hall_qa_restored")[0]
    assert original.audio_port.media_ready(OLD)


def test_hall_inventory_reports_unknown_unmapped_missing_and_wrong_site(tmp_path):
    """独立核对文档与录音，不自动把不同库的换证条目视作同一文件。"""
    cfg = _config(SITE_1F_RAMP)
    cfg.hall_doc_audio_map = {
        GUIDE: OLD, "KB_MAT_DL_RENEW": "hall/renew.wav", "D": "hall/missing.wav",
    }
    assets = OfflineSpeechAdapter(tmp_path).for_site(cfg)
    report = check_hall_inventory(cfg, ["DL-RENEW-EXPIRY", "D", GUIDE], assets.media_ready)
    assert report == {
        "unmapped": ["DL-RENEW-EXPIRY"],
        "unknown_docs": ["KB_MAT_DL_RENEW"],
        "invalid_mappings": [GUIDE],
        "unavailable": ["D -> hall/missing.wav"],
        "fallback_unavailable": ["hall/hall_fallback_human.wav"],
    }


def test_hdu_site_identity_and_authorized_files(tmp_path):
    """同一地址、同一文件名也要核对站点。错站、缺站点或 HDU 索引不符都不能放行。"""
    host = "127.0.0.1"
    (tmp_path / "hall").mkdir()
    name = "hall/guide.pcm"
    (tmp_path / name).write_bytes(bytes(16))
    one, eight = (_config(site) for site in SITES)
    for cfg in (one, eight):
        cfg.hall_doc_audio_map = {"D": name}
    raw = OfflineSpeechAdapter(tmp_path, doc_audio={"D": name})
    server = create_hdu_server(raw.for_site(eight), (host, 0), eight.windows, host)
    with server:
        thread = threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            remote = HduSpeechClient(host, server.server_port)
            for client in (remote, remote.for_site(one)):
                assert not client.media_ready(name)
                assert not client.resolve_hall_answer_audio(_answer("D"))
            current = remote.for_site(eight)
            assert current.media_ready(name)
            assert current.resolve_hall_answer_audio(_answer("D")) == name
            eight.hall_doc_audio_map = {"wrong_doc": name}
            assert not remote.for_site(eight).media_ready(name)
            eight.hall_doc_audio_map = {"D": "hall/other.pcm"}
            assert not raw.for_site(eight).resolve_hall_answer_audio(_answer("D"))
            assert not remote.for_site(eight).resolve_hall_answer_audio(_answer("D"))
        finally:
            server.shutdown()
            thread.join(timeout=2)


@pytest.mark.parametrize("site", SITES)
def test_muted_hall_keeps_display_only(tmp_path, site):
    """合法静音问答和叫号不发播放或制备请求。"""
    cfg = _config(site)
    calls = []
    cfg.hall_audio_muted = True
    kb = FakeHallKnowledgePort()
    kb.query_approved_kb = lambda *a, **kw: _answer(GUIDE, OLD)
    audit = FakeAuditLogPort()
    synthesize = Mock()
    assets = OfflineSpeechAdapter(tmp_path, synthesize=synthesize)
    bundle = build_adapters_from_site_config(
        cfg, rpc_client=_rpc(calls), offline_speech_port=assets
    )
    orch = _orch(site, bundle, audit, hall_kb_port=kb)
    orch.config.hall_audio_muted = True
    assert orch.run_self_check(9000, "op").passed
    calls.clear()
    orch.handle_hall_query(HallQueryRequest(query_text="窗口", timestamp_ms=10000))
    assert audit.order[-1].metadata["muted"] is True
    record = QueueCallRecord(
        ticket_no="A109", window_id="W01", source=QueueSource.MANUAL, timestamp_ms=10100
    )
    orch.handle_queue_call(10100, record)
    assert audit.order[-1].metadata["audio_mode"] == "muted_display_only"
    assert not calls
    synthesize.assert_not_called()


def test_old_wav_with_no_site_mapping_cannot_be_inferred_or_forced(tmp_path):
    """复现 STD-03 的真实文件名，确认旧素材确实可读而本站没有批准该录音。"""
    name = "hall/KB_GUIDE_W03.wav"
    (tmp_path / "hall").mkdir()
    with wave.open(str(tmp_path / name), "wb") as wav:
        wav.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        wav.writeframes(bytes(64))
    eight = _config(SITE_8F_HALL)
    eight.hall_doc_audio_map = {GUIDE: name}
    assets = OfflineSpeechAdapter(tmp_path)
    assert assets.for_site(eight).resolve_hall_answer_audio(_answer(GUIDE)) == name
    one = _config(SITE_1F_RAMP)
    for mapping in ({}, {GUIDE: name}):
        one.hall_doc_audio_map = mapping
        local = assets.for_site(one)
        assert not local.resolve_hall_answer_audio(_answer(GUIDE))
        assert not local.resolve_hall_answer_audio(_answer(GUIDE, name))
        assert not local.media_ready(name)
    assert assets.for_site(eight).media_ready(name)


def test_stale_window_table_rejected_before_synthesis_or_bind(tmp_path):
    """两个站点同名 W01 不能互换，防止 B1 合成或 B2 取片时使用旧指引。"""
    one, eight = (_config(site) for site in SITES)
    synth = Mock(return_value=bytes(16))
    assets = OfflineSpeechAdapter(tmp_path, synthesize=synth).for_site(one)
    win = eight.windows[0]
    call = QueueCallRecord(
        ticket_no="A109", window_id="W01", source=QueueSource.MANUAL, timestamp_ms=10000
    )
    assert not assets.prepare_queue_call_audio(call, win.label, win.direction_hint, "旧站提示")
    synth.assert_not_called()
    with pytest.raises(ValueError, match="窗口表"):
        create_hdu_server(assets, ("127.0.0.1", 0), eight.windows, "127.0.0.1")


@pytest.mark.parametrize("site", SITES)
def test_normal_publicity_still_dispatches_once(tmp_path, site):
    """提供真实可读的模拟红灯素材后，两站动作、播放和审计仍正常。"""
    from contracts.models import LampPhase

    (tmp_path / RED).write_bytes(bytes(64))
    assets = OfflineSpeechAdapter(tmp_path, synthesize=lambda _: bytes(16))
    calls = []
    bundle = build_adapters_from_site_config(
        _config(site), rpc_client=_rpc(calls), offline_speech_port=assets
    )
    audit = FakeAuditLogPort()
    orch = _orch(site, bundle, audit)
    assert orch.run_self_check(9000, "op").passed
    bundle.signal_port.set_phase(LampPhase.RED, timestamp_ms=10000)
    assert orch.handle_traffic_publicity_step(10100).executed
    assert calls.count("SendMotionCommand") == calls.count("PlayMediaFile") == 1
    assert audit.order[-1].result == "EXECUTED"
