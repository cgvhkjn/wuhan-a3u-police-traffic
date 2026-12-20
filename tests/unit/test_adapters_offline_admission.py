"""离线装配、逐文件预检、问答跨站隔离和交付清单核对。只用模拟 RPC 与回环。"""

import threading
from functools import partial
import wave
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from unittest.mock import Mock, patch

import pytest

from adapters import (
    A3UAudioAdapter,
    AimDKRpcClient,
    HduSpeechClient,
    OfflineSpeechAdapter as LocalAssets,
    RpcResponse,
    build_adapters_from_site_config,
    check_hall_inventory,
    create_hdu_server,
)
from contracts.models import HallQueryRequest, HallQueryResult, QueueCallRecord, QueueSource
from orchestrator import build_orchestrator_from_files, load_site_config
from orchestrator.config_loader import load_approved_actions
from tests.fakes.in_memory_ports import FakeAuditLogPort, FakeHallKnowledgePort
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    SITE_8F_HALL,
    TIMING_PLANS_YAML,
)

OfflineSpeechAdapter = partial(LocalAssets, simulation_only=True)
SITES = [SITE_1F_RAMP, SITE_8F_HALL]
GUIDE = "KB_GUIDE_W03"
OLD = "hall/KB_GUIDE_W03.pcm"
RED = "traffic_red_publicity.pcm"


def _config(site, hardware=True):
    cfg = load_site_config(site)
    if hardware:
        cfg.mode = "hardware"
    return cfg


def _rpc(calls, *, motion_resets=None):
    """固定服务健康回执，音频素材是否就绪由另一条通道独立判断。"""
    def transport(method, url, payload, timeout):
        op = url.rsplit("/", 1)[-1]
        calls.append(op)
        if op == "SendMotionCommand" and motion_resets is not None:
            motion_resets.append(payload["cmd_reset"])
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


@pytest.fixture
def start_mock_hardware(request):
    """仅在内存测试中启动监控器，不修改正式审核配置。"""
    from orchestrator.runtime import OrchestratorSupervisor

    def start(orch, now):
        assert orch.config.mode == "hardware"
        supervisor = OrchestratorSupervisor(orch, now_ms_fn=lambda: now)
        def finish():
            supervisor.stop()
            assert not supervisor.is_running

        request.addfinalizer(finish)
        report = supervisor.start()
        assert report.passed, report.details
        assert supervisor.is_running and supervisor._orch is orch
        if hasattr(orch, "get_business_readiness"):
            assert orch.get_business_readiness() == (True, {})
        return report

    return start


def _orch(site, bundle, audit, **ports):
    kb = ports.setdefault("hall_kb_port", FakeHallKnowledgePort())
    kb.site_id = _config(site).site_id
    kb.supports_site = lambda site_id: site_id == kb.site_id
    kb.site_doc_count = lambda site_id: int(kb.supports_site(site_id))  # 仅模拟本站一条审核记录
    actions = {
        key: unit.model_copy(update={"approved_by": "TEST_ONLY_IN_MEMORY"})
        for key, unit in load_approved_actions(APPROVED_ACTIONS_YAML).items()
    }
    with (
        patch("orchestrator.runtime.load_site_config", return_value=_config(site)),
        patch("orchestrator.runtime.load_approved_actions", return_value=actions),
    ):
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
def test_live_preflight_and_final_recheck(tmp_path, site, start_mock_hardware):
    """服务健康时仍逐文件核对。预检不派发，播放前删除或清空文件仍会被拒绝。"""
    calls = []
    assets = OfflineSpeechAdapter(tmp_path, synthesize=lambda _: bytes(16))
    bundle = build_adapters_from_site_config(
        _config(site), rpc_client=_rpc(calls), offline_speech_port=assets
    )
    audio = bundle.audio_port
    assert start_mock_hardware(_orch(site, bundle, FakeAuditLogPort()), 10000).passed
    calls.clear()
    assert not audio.media_ready(RED)
    (tmp_path / RED).write_bytes(bytes(32))
    assert audio.media_ready(RED)
    assert not audio.media_ready("../" + RED)
    (tmp_path / RED).write_bytes(b"")
    assert not audio.play_media_file(RED, "req")[0]
    assert not calls
    (tmp_path / RED).write_bytes(bytes(32))
    assert audio.action_media_ready("traffic_stop_publicity", RED)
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
    assert current.offline_speech_port.resolve_hall_answer_audio(_answer("D")) == "hall/shared.pcm"
    assert current.audio_port.play_media_file("hall/shared.pcm", "hall_qa_current")[0]
    restored = bind(eight)
    assert restored.offline_speech_port.resolve_hall_answer_audio(_answer(GUIDE)) == OLD
    assert restored.audio_port.play_media_file(OLD, "hall_qa_restored")[0]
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
def test_muted_hall_keeps_display_only(tmp_path, site, start_mock_hardware):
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
    assert start_mock_hardware(orch, 9000).passed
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
def test_normal_publicity_still_dispatches_once(tmp_path, site, start_mock_hardware):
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
    assert start_mock_hardware(orch, 9000).passed
    bundle.signal_port.set_phase(LampPhase.RED, timestamp_ms=10000)
    assert orch.handle_traffic_publicity_step(10100).executed
    assert calls.count("SendMotionCommand") == calls.count("PlayMediaFile") == 1
    assert audit.order[-1].result == "EXECUTED"


@contextmanager
def _loopback(assets, cfg):
    """实际经过 HTTP 编解码和 HDU 请求分派，所有素材仅在临时目录。"""
    host = "127.0.0.1"
    with create_hdu_server(assets.for_site(cfg), (host, 0), cfg.windows, host) as srv:
        thread = threading.Thread(target=srv.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            yield HduSpeechClient(host, srv.server_port), f"http://{host}:{srv.server_port}"
        finally:
            srv.shutdown()
            thread.join(timeout=2)


def _prepare_ticket(port, win, ticket="A109"):
    record = QueueCallRecord(
        ticket_no=ticket, window_id=win.window_id, source=QueueSource.API, timestamp_ms=10000,
    )
    return port.prepare_queue_call_audio(record, win.label, win.direction_hint, "模拟叫号")


@pytest.mark.parametrize("site,other", [SITES, SITES[::-1]])
def test_all_routes_check_site_even_with_identical_windows(tmp_path, site, other):
    """复制完全相同的窗口和文件配置，两个方向的错站请求都不能通过。"""
    cfg = _config(site)
    cfg.hall_doc_audio_map = {"A": "answer.pcm"}
    wrong = cfg.model_copy(update={"site_id": _config(other).site_id})
    win = cfg.windows[0]
    synth = Mock(return_value=bytes(16))
    assets = OfflineSpeechAdapter(tmp_path, synthesize=synth)
    for name in (RED, "legacy.pcm", "answer.pcm"):
        (tmp_path / name).write_bytes(bytes(16))
    with _loopback(assets, cfg) as (remote, base):
        for port in (remote, remote.for_site(wrong)):
            assert not port.health_check()
            assert not port.media_ready(RED)
            assert not port.resolve_hall_answer_audio(_answer("A"))
            assert not _prepare_ticket(port, win)
        rpc = AimDKRpcClient()
        requests = {
            "/health": {"purpose": "health"},
            "/ready": {"name": RED, "purpose": "action:traffic_stop_publicity", "docs": []},
            "/hall": {
                "matched_doc_ids": ["A"], "selected_doc_id": "A", "purpose": "answer",
                "needs_human_review": False, "docs": ["A"],
            },
            "/queue": {
                "ticket": "A109", "window": win.window_id, "label": win.label,
                "hint": win.direction_hint, "purpose": "queue",
            },
        }
        for route, payload in requests.items():
            for missing in ({}, {"site_id": ""}, {"site_id": wrong.site_id}):
                data = {**payload, **missing, "request_id": "a" * 32}
                reply = rpc.post_json(base + route, data)
                assert reply.ok and reply.data["site_id"] == cfg.site_id
                assert not reply.data["ready"] and not reply.data["name"]
        synth.assert_not_called()
        for name, allowed in [(RED, True), ("legacy.pcm", False)]:
            data = {
                "site_id": cfg.site_id, "name": name, "request_id": "e" * 32,
                "purpose": "action:traffic_stop_publicity", "docs": [],
            }
            assert rpc.post_json(base + "/ready", data).data["ready"] is allowed
        current = remote.for_site(cfg)
        assert current.health_check() and current.media_ready(RED)
        assert current.resolve_hall_answer_audio(_answer("A")) == "answer.pcm"
        assert current.media_ready(_prepare_ticket(current, win))
        synth.assert_called_once()


@pytest.mark.parametrize("echo", [None, "", "other-site"])
def test_missing_or_inconsistent_site_echo_fails_closed(echo):
    """其他字段完全正确也不能接受漏站或错站回执。"""
    cfg = _config(SITES[0])
    cfg.hall_doc_audio_map = {"A": "a.pcm"}
    seen = []

    def transport(method, url, payload, timeout):
        op = url.rsplit("/", 1)[-1]
        seen.append((op, payload["site_id"]))
        data = {
            **payload, "ready": True, "name": RED, "docs": [],
        }
        if op == "hall":
            data.update(name="a.pcm", docs=["A"], selected_doc_id="A")
        if op == "queue":
            data.update(name=f'queue/call_{payload["request_id"]}.wav')
        data.pop("site_id")
        if echo is not None:
            data["site_id"] = echo
        return RpcResponse(True, 200, data)

    rpc = AimDKRpcClient(transport=transport)
    port = HduSpeechClient("127.0.0.1", 12345, client=rpc).for_site(cfg)
    assert not port.health_check()
    assert not port.media_ready(RED)
    assert not port.resolve_hall_answer_audio(_answer("A"))
    assert not _prepare_ticket(port, cfg.windows[0])
    assert seen == [(op, cfg.site_id) for op in ("health", "ready", "hall", "queue")]


@pytest.mark.parametrize("site", SITES)
def test_hall_full_associations_and_final_source(tmp_path, site):
    """同文件关联文档不同即拒绝。多候选有明确来源才接受，转人工只返回兜底。"""
    cfg = _config(site)
    cfg.hall_doc_audio_map = {"A": "a.pcm", "B": "b.pcm", "C": "a.pcm"}
    cfg.hall_fallback_audio_file = "human.pcm"
    for name in ("a.pcm", "b.pcm", "human.pcm"):
        (tmp_path / name).write_bytes(bytes(16))
    assets = OfflineSpeechAdapter(tmp_path)
    with _loopback(assets, cfg) as (remote, base):
        partial = cfg.model_copy(update={"hall_doc_audio_map": {"A": "a.pcm"}})
        assert not remote.for_site(partial).resolve_hall_answer_audio(_answer("A"))
        assert not remote.for_site(partial).media_ready("a.pcm")
        for port in (remote.for_site(cfg), assets.for_site(cfg)):
            result = _answer("A")
            result.matched_doc_ids.append("B")
            assert not port.resolve_hall_answer_audio(result)
            selected = result.model_copy(update={"selected_doc_id": "A"})
            assert port.resolve_hall_answer_audio(selected) == "a.pcm"
            selected.offline_audio_file = "b.pcm"
            assert not port.resolve_hall_answer_audio(selected)
            selected.needs_human_review = True
            assert port.resolve_hall_answer_audio(selected) == "human.pcm"
            for ids in ([], ["B"], ["B", "C"]):
                wrong = result.model_copy(update={"matched_doc_ids": ids, "selected_doc_id": "A"})
                assert not port.resolve_hall_answer_audio(wrong)
        data = {
            "purpose": "answer", "request_id": "c" * 32,
            "site_id": cfg.site_id, "matched_doc_ids": ["B"], "selected_doc_id": "A",
            "docs": ["A", "C"], "needs_human_review": False,
        }
        assert not AimDKRpcClient().post_json(base + "/hall", data).data["name"]


@pytest.mark.parametrize("hardware", [False, True])
def test_purpose_isolation_and_queue_grants(tmp_path, hardware):
    """两种装配都拒绝错用途、同票旧轮次、其他票和已消费的文件。"""
    cfg = _config(SITES[0], hardware)
    cfg.hall_fallback_audio_file = "human.pcm"
    cfg.hall_doc_audio_map = {
        "A": "a.pcm", "B": RED, "C": "clips/a.pcm", "D": "human.pcm",
    }
    (tmp_path / "clips").mkdir()
    actions = load_approved_actions(APPROVED_ACTIONS_YAML)
    for name in ["a.pcm", "human.pcm", "legacy.pcm", "clips/a.pcm"]:
        (tmp_path / name).write_bytes(bytes(16))
    for unit in actions.values():
        (tmp_path / unit.offline_audio_file).write_bytes(bytes(16))
    assets = OfflineSpeechAdapter(tmp_path, synthesize=lambda _: bytes(16))
    calls = []
    bundle = build_adapters_from_site_config(
        cfg, offline_speech_port=assets, rpc_client=_rpc(calls),
    )
    port, audio = bundle.offline_speech_port, bundle.audio_port
    assert port.hall.actions == {key: unit.offline_audio_file for key, unit in actions.items()}
    assert port.hall.docs == {"A": "a.pcm"}
    for name in ("legacy.pcm", "clips/a.pcm"):
        assert not audio.media_ready(name)
    for name in ("a.pcm", "human.pcm", "legacy.pcm", "helmet_reminder.pcm"):
        assert not audio.play_media_file(name, "traffic_stop_publicity_test")[0]
    assert not audio.play_media_file(RED, "hall_qa_test")[0]
    assert not audio.play_media_file(RED, "queue_A109_test")[0]
    first = _prepare_ticket(port, cfg.windows[0])
    assert audio.media_ready(first)
    second = _prepare_ticket(port, cfg.windows[0])
    assert second and first != second and (tmp_path / first).is_file()
    assert not audio.media_ready(first)
    assert not assets.for_site(cfg).media_ready(second)
    assert not audio.play_media_file(second, "hall_qa_test")[0]
    assert not audio.play_media_file(second, "queue_B109_test")[0]
    assert not calls
    assert audio.play_media_file(second, "queue_A109_test")[0]
    assert not audio.play_media_file(second, "queue_A109_repeat")[0]
    for key, unit in actions.items():
        assert audio.action_media_ready(key, unit.offline_audio_file)
        assert audio.play_media_file(unit.offline_audio_file, f"{key}_test")[0]
    if hardware:
        assert calls == ["PlayMediaFile"] * (len(actions) + 1)
    else:
        assert len(audio.media_history) == len(actions) + 1


def test_hdu_rejects_unbound_server_and_mismatched_action_use(tmp_path):
    """服务必须独立绑定站点，主控与 HDU 各自登记的用途必须一致。"""
    cfg = _config(SITES[0])
    (tmp_path / RED).write_bytes(bytes(16))
    assets = OfflineSpeechAdapter(tmp_path, action_audio={"helmet_reminder": RED})
    with pytest.raises(ValueError, match="绑定站点"):
        create_hdu_server(assets, ("127.0.0.1", 0), cfg.windows, "127.0.0.1")
    with _loopback(assets, cfg) as (remote, base):
        assert not remote.for_site(cfg).media_ready(RED)
        current = HduSpeechClient(
            "127.0.0.1", int(base.rsplit(":", 1)[1]), action_audio={"helmet_reminder": RED},
        )
        assert current.for_site(cfg).media_ready(RED)


def test_same_ticket_late_completion_never_replaces_current_call(tmp_path):
    """人工阻塞第一轮，第二轮先成功，再放行旧轮次，确保旧录音拿不到授权。"""
    cfg = _config(SITES[0])
    started = threading.Event()
    release = threading.Event()

    def synthesize(text):
        if not started.is_set():
            started.set()
            assert release.wait(5)
        return bytes(16)

    port = OfflineSpeechAdapter(tmp_path, synthesize=synthesize, keep=1).for_site(cfg)
    win = cfg.windows[0]
    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(_prepare_ticket, port, win)
        try:
            assert started.wait(5)
            latest = _prepare_ticket(port, win)
            assert port.media_ready(latest)
        finally:
            release.set()
        assert old.result(timeout=5) == ""
    assert port.media_ready(latest)
    assert len(list((tmp_path / "queue").glob("call_*.wav"))) == 1


def test_hdu_ready_requires_current_queue_request(tmp_path):
    """伪造、遗漏、串用请求号以及同票上一轮都不能凭仍在磁盘的文件通过。"""
    cfg = _config(SITES[1])
    win = cfg.windows[0]
    rpc = AimDKRpcClient()
    assets = OfflineSpeechAdapter(tmp_path, synthesize=lambda _: bytes(16))
    with _loopback(assets, cfg) as (_, base):
        def prepare(request_id):
            data = {
                "site_id": cfg.site_id, "request_id": request_id, "window": win.window_id,
                "purpose": "queue",
                "ticket": "A109", "label": win.label, "hint": win.direction_hint,
            }
            reply = rpc.post_json(base + "/queue", data).data
            assert reply["request_id"] == request_id and reply["site_id"] == cfg.site_id
            return reply["name"]

        def ready(name, **fields):
            data = {
                "site_id": cfg.site_id, "name": name, "purpose": "queue", "docs": [], **fields,
            }
            return rpc.post_json(base + "/ready", data).data["ready"]

        first = prepare("a" * 32)
        assert not ready(first)
        assert not ready(first, request_id="b" * 32)
        assert ready(first, request_id="a" * 32)
        second = prepare("b" * 32)
        assert (tmp_path / first).is_file()
        assert not ready(first, request_id="a" * 32)
        assert not ready(second, request_id="a" * 32)
        assert ready(second, request_id="b" * 32)


@pytest.mark.parametrize("site", SITES)
@pytest.mark.parametrize("route", ["publicity", "hall", "queue"])
def test_missing_offline_media_never_sends_tts(tmp_path, site, route, start_mock_hardware):
    from contracts.models import LampPhase

    calls = []
    cfg = _config(site)
    assert cfg.network_mode == "offline_lan"
    # 自检所需词干齐备，故意缺少票号、窗口、问答和宣传文件。
    (tmp_path / "clips").mkdir()
    for stem in ("请", "号办理人前往"):
        with wave.open(str(tmp_path / "clips" / f"{stem}.wav"), "wb") as writer:
            writer.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
            writer.writeframes(bytes(16))
    assets = OfflineSpeechAdapter(tmp_path)
    bundle = build_adapters_from_site_config(
        cfg, rpc_client=_rpc(calls), offline_speech_port=assets,
    )
    audit = FakeAuditLogPort()
    orch = _orch(site, bundle, audit)
    assert start_mock_hardware(orch, 9000).passed
    calls.clear()
    if route == "publicity":
        bundle.signal_port.set_phase(LampPhase.RED, timestamp_ms=10000)
        assert not orch.handle_traffic_publicity_step(10100).executed
    elif route == "hall":
        orch.handle_hall_query(HallQueryRequest(query_text="换证", timestamp_ms=10100))
    else:
        record = QueueCallRecord(
            ticket_no="A109", window_id="W01", source=QueueSource.MANUAL, timestamp_ms=10100
        )
        orch.handle_queue_call(10100, record)
    print(cfg.site_id, route, calls, audit.order[-1].result)
    assert not {"PlayTTS", "PlayMediaFile", "SendMotionCommand"}.intersection(calls)
