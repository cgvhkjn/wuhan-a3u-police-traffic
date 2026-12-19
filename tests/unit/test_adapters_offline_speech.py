"""离线语音适配回归。素材全部为临时生成的采样值，不访问设备。"""

import threading
from functools import partial
import wave
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from adapters import (
    A3UAudioAdapter,
    AimDKRpcClient,
    HduSpeechClient,
    OfflineSpeechAdapter as LocalAssets,
    RpcResponse,
    build_adapters_from_site_config,
    create_hdu_server,
)
from contracts.models import HallQueryRequest, HallQueryResult, QueueCallRecord, QueueSource
from contracts.ports import OfflineSpeechAssetPort
from orchestrator import build_orchestrator_from_files, load_site_config, verify_port_bindings
from tests.fakes.in_memory_ports import FakeAuditLogPort, FakeHallKnowledgePort
from tests.scenarios.helpers import (
    APPROVED_ACTIONS_YAML,
    SITE_1F_RAMP,
    SITE_8F_HALL,
    TIMING_PLANS_YAML,
)

OfflineSpeechAdapter = partial(LocalAssets, simulation_only=True)
CALL = QueueCallRecord(
    ticket_no="A109", window_id="W01", source=QueueSource.MANUAL, timestamp_ms=10000
)


def _wav(path: Path, sample: int, rate=16000, channels=1, width=2):
    path.parent.mkdir(parents=True, exist_ok=True)
    with wave.open(str(path), "wb") as writer:
        writer.setparams((channels, width, rate, 0, "NONE", "not compressed"))
        writer.writeframes(bytes([sample, 0]) * 8)


def _clips(root, label="1号窗口", hint="左侧"):
    for index, token in enumerate(["请", *"A109", "号办理人前往", label, hint], start=1):
        _wav(root / "clips" / f"{token}.wav", index)


def _prepare(assets):
    return assets.prepare_queue_call_audio(CALL, "1号窗口", "左侧", "请 A109 号办理人前往 1号窗口，左侧。")


def test_join_order_and_file_header(tmp_path):
    """逐样本验证词干、四位票号、窗口和方向的顺序，避免重复拼入文件头。"""
    assets = OfflineSpeechAdapter(tmp_path)
    assert not assets.health_check()
    _clips(tmp_path)
    assert assets.health_check()
    name = _prepare(assets)
    assert name.startswith("queue/") and "A109" not in name
    path = tmp_path / name
    assert path.stat().st_size == 44 + 8 * 16
    with wave.open(str(path), "rb") as reader:
        assert reader.getparams()[:4] == (1, 2, 16000, 64)
        assert reader.readframes(64) == b"".join(bytes([i, 0]) * 8 for i in range(1, 9))


@pytest.mark.parametrize("defect", ["missing", "empty", "truncated", "rate", "channels", "width"])
def test_reject_incomplete_call(tmp_path, defect):
    """任意一个片段有问题时不允许发布残句。"""
    _clips(tmp_path)
    path = tmp_path / "clips/9.wav"
    if defect == "missing":
        path.unlink()
    elif defect == "empty":
        path.write_bytes(b"")
    elif defect == "truncated":
        path.write_bytes(path.read_bytes()[:-2])
    else:
        _wav(path, 1, **{defect: {"rate": 8000, "channels": 2, "width": 1}[defect]})
    assert _prepare(OfflineSpeechAdapter(tmp_path)) == ""
    assert not list(tmp_path.glob("queue/*"))


def test_concurrent_publication_and_rolling_cleanup(tmp_path):
    """并发请求不能重名或覆盖预置文件，重启后也只清理本服务历史输出。"""
    _clips(tmp_path)
    assets = OfflineSpeechAdapter(tmp_path, keep=3)
    first = _prepare(assets)
    fixed = tmp_path / "queue/call_manual.wav"
    _wav(fixed, 1)
    with ThreadPoolExecutor(max_workers=4) as pool:
        names = list(pool.map(lambda _: _prepare(assets), range(12)))
    assert all(names) and len(set(names)) == 12
    restarted = OfflineSpeechAdapter(tmp_path, keep=3)
    latest = _prepare(restarted)
    assert restarted.media_ready(latest)
    assert not (tmp_path / first).exists()
    assert fixed.is_file() and (tmp_path / latest).is_file()
    with wave.open(str(tmp_path / latest)) as saved:
        assert saved.getnframes() == 64
    assert not assets.media_ready(latest)
    assert len(list((tmp_path / "queue").iterdir())) == 4


def test_a1_single_doc_and_human_only(tmp_path):
    """人工复核不能沿用低置信度的文档录音，多个命中不猜测文件名。"""
    _wav(tmp_path / "hall/renew.wav", 1)
    _wav(tmp_path / "hall/manual.wav", 2)
    assets = OfflineSpeechAdapter(
        tmp_path, doc_audio={"D": "hall/renew.wav"}, fallback="hall/manual.wav"
    )
    res = HallQueryResult(answer_text="换证", confidence=1, matched_doc_ids=["D"])
    assert assets.resolve_hall_answer_audio(res) == "hall/renew.wav"
    res.matched_doc_ids.append("E")
    assert not assets.resolve_hall_answer_audio(res)
    res.offline_audio_file = "hall/renew.wav"
    assert not assets.resolve_hall_answer_audio(res)
    res.matched_doc_ids = ["D"]
    assert assets.resolve_hall_answer_audio(res) == "hall/renew.wav"
    res.needs_human_review = True
    assert assets.resolve_hall_answer_audio(res) == "hall/manual.wav"
    (tmp_path / "hall/manual.wav").unlink()
    assert not assets.resolve_hall_answer_audio(res)


@pytest.mark.parametrize("name", [
    "", "absent.pcm", "empty.pcm", "odd.pcm", "bad.wav", "../other.pcm",
    "/outside.wav", "C:/file.pcm", "hall/../other.pcm", "hall\\other.pcm", "other.txt",
])
def test_hardware_rejects_missing_or_unsafe_media_before_rpc(tmp_path, name):
    """即便设备总是返回成功，校验失败也不能发出播放请求。"""
    calls = []

    def transport(method, url, payload, timeout):
        calls.append(url)
        return RpcResponse(True, 200, {"is_sucess": True, "trace_id": "ok"})

    (tmp_path / "empty.pcm").touch()
    (tmp_path / "odd.pcm").write_bytes(b"x")
    (tmp_path / "bad.wav").write_bytes(b"not wave")
    (tmp_path / "other.pcm").write_bytes(bytes(8))
    client = AimDKRpcClient(transport=transport)
    audio = A3UAudioAdapter(
        rpc_client=client, media_ready=OfflineSpeechAdapter(tmp_path).media_ready
    )
    assert not audio.play_media_file(name, "req")[0]
    assert not A3UAudioAdapter(rpc_client=client).play_media_file("other.pcm", "req")[0]
    assert not calls
    assert audio.play_media_file("other.pcm", "req") == (True, "ok")
    assert len(calls) == 1


def test_b1_pcm_callback_and_failed_publication(tmp_path, monkeypatch):
    """可注入无模型测试后端，写入失败不能遗留半成品。"""
    seen = []

    def synthesize(text):
        seen.append(text)
        return bytes(16)

    assets = OfflineSpeechAdapter(tmp_path, synthesize=synthesize)
    name = _prepare(assets)
    assert assets.media_ready(name)
    assert seen == ["请 A 1 0 9 号办理人前往 1号窗口，左侧。"]
    assert not _prepare(OfflineSpeechAdapter(tmp_path, synthesize=lambda _: b"x"))

    def disk_full(*args):
        raise OSError("disk full")

    monkeypatch.setattr(Path, "replace", disk_full)
    assert not _prepare(assets)
    assert list((tmp_path / "queue").iterdir()) == [tmp_path / name]


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def test_both_sites_orchestrator(tmp_path, site):
    """真实站点配置配合仿真端口，问答和叫号各发一次，缺片不得转在线或假报成功。"""
    cfg = load_site_config(site)
    win = cfg.windows[0]
    _clips(tmp_path, win.label, win.direction_hint)
    _wav(tmp_path / "hall/demo.wav", 4)
    cfg.hall_doc_audio_map = {"demo": "hall/demo.wav"}
    assets = OfflineSpeechAdapter(tmp_path)
    bundle = build_adapters_from_site_config(cfg, offline_speech_port=assets)
    ports = bundle.as_orchestrator_kwargs()
    assert isinstance(ports["offline_speech_port"], OfflineSpeechAssetPort)
    audit = FakeAuditLogPort()
    ports["audit_port"] = audit
    kb = FakeHallKnowledgePort()
    kb.query_approved_kb = lambda *a, **kw: HallQueryResult(
        answer_text="测试", confidence=1, matched_doc_ids=["demo"]
    )
    ports["hall_kb_port"] = kb
    assert all(s.compliant for s in verify_port_bindings(**ports))
    orch = build_orchestrator_from_files(site, APPROVED_ACTIONS_YAML, TIMING_PLANS_YAML, **ports)
    assert orch.run_self_check(9000, "op").passed
    orch.handle_hall_query(HallQueryRequest(query_text="测试", timestamp_ms=9500))
    assert audit.order[-1].result == "ANSWERED"
    assert orch.handle_queue_call(10000, CALL) == CALL
    assert audit.order[-1].result == "CALLED"
    history = bundle.audio_port.media_history
    assert len(history) == 2 and history[0][0] == "hall/demo.wav"
    assert history[1][0].startswith("queue/") and assets.media_ready(history[1][0])
    orch.handle_queue_call(11000, CALL.model_copy(update={"ticket_no": "B109"}))
    assert audit.order[-1].result == "AUDIO_FAIL"
    assert len(history) == 2 and not bundle.audio_port.tts_history


def test_hdu_loopback_and_playback_recheck(tmp_path):
    """本机回环验证主控与 HDU 分离，阻止过期文件、错站窗口及离线在线回退。"""
    cfg = load_site_config(SITE_8F_HALL).model_copy(update={"mode": "hardware"})
    win = cfg.windows[0]
    _clips(tmp_path, win.label, win.direction_hint)
    _wav(tmp_path / "hall/demo.wav", 3)
    calls = []

    def transport(method, url, payload, timeout):
        calls.append(url.split("/")[-1])
        return RpcResponse(True, 200, {"is_sucess": True, "trace_id": "played"})

    host = "127.0.0.1"
    cfg.aimdk.hdu_ip = host
    cfg.hall_doc_audio_map = {"demo": "hall/demo.wav"}
    hdu = OfflineSpeechAdapter(tmp_path).for_site(cfg)
    with create_hdu_server(hdu, (host, 0), cfg.windows, host) as srv:
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            client = HduSpeechClient(host, srv.server_port).for_site(cfg)
            assert client.health_check()
            res = HallQueryResult(answer_text="测试", confidence=1, matched_doc_ids=["demo"])
            assert client.resolve_hall_answer_audio(res) == "hall/demo.wav"
            assert not client.prepare_queue_call_audio(CALL, win.label, "错误方向", "测试")
            bundle = build_adapters_from_site_config(
                cfg, rpc_client=AimDKRpcClient(transport=transport), offline_speech_port=client
            )
            bound = bundle.offline_speech_port
            name = bound.prepare_queue_call_audio(CALL, win.label, win.direction_hint, "测试")
            assert bound.media_ready(name)
            assert not client.media_ready(name)
            trace = "queue_A109_12345678"
            assert bundle.audio_port.play_media_file(name, trace) == (True, "played")
            assert not bundle.audio_port.play_media_file(name, trace)[0]
            name = bound.prepare_queue_call_audio(CALL, win.label, win.direction_hint, "测试")
            assert bound.media_ready(name)
            (tmp_path / name).unlink()
            assert not bundle.audio_port.play_media_file(name, "queue_A109_abcdef12")[0]
            assert not bundle.audio_port.play_tts("无离线文件", "req3")[0]
            assert calls == ["PlayMediaFile"]
        finally:
            srv.shutdown()
            thread.join(timeout=2)


def test_hardware_rejects_wrong_hdu():
    """主控不能用其他节点的文件存在性作为本机播放依据。"""
    cfg = load_site_config(SITE_8F_HALL).model_copy(update={"mode": "hardware"})
    client = HduSpeechClient("127.0.0.1", 12345)
    with pytest.raises(ValueError, match="同一台 HDU"):
        build_adapters_from_site_config(cfg, offline_speech_port=client)


@pytest.mark.parametrize("reply", [
    RpcResponse(False, 0, error="timeout"),
    RpcResponse(True, 200, {"ready": True, "name": "other.wav"}),
    RpcResponse(True, 200, {"ready": "true", "name": "clip.wav"}),
])
def test_uncertain_file_check_never_plays(reply):
    """网络超时、错文件、伪布尔值都不能放行播放。"""
    calls = []
    cfg = load_site_config(SITE_8F_HALL)
    cfg.hall_doc_audio_map = {"D": "clip.wav"}

    def transport(method, url, payload, timeout):
        calls.append(url.split("/")[-1])
        return RpcResponse(
            reply.ok, reply.status_code,
            {**payload, **reply.data}, error=reply.error,
        )

    rpc = AimDKRpcClient(transport=transport)
    client = HduSpeechClient("127.0.0.1", 12345, client=rpc).for_site(cfg)
    audio = A3UAudioAdapter(rpc_client=rpc, media_ready=client.media_ready)
    assert audio.play_media_file("clip.wav", "test") == (False, "test")
    assert calls == ["ready"]


@pytest.mark.parametrize("hint", ["", "  ", "前方左侧。"])
def test_b1_hdu_and_local_use_same_ticket_text(tmp_path, hint):
    """回环和本地调用都逐字读票号，不拆窗口号，不产生多余标点。"""
    win = load_site_config(SITE_8F_HALL).windows[0].model_copy(
        update={"label": "12号窗口", "direction_hint": hint}
    )
    seen = []

    def synthesize(text):
        seen.append(text)
        return bytes(16)

    assets = OfflineSpeechAdapter(tmp_path, synthesize=synthesize)
    raw = f"请 A109 号办理人前往 12号窗口，{hint}。"
    assert assets.prepare_queue_call_audio(CALL, win.label, hint, raw)
    host = "127.0.0.1"
    cfg = load_site_config(SITE_8F_HALL)
    cfg.windows = [win]
    with create_hdu_server(assets.for_site(cfg), (host, 0), [win], host) as srv:
        thread = threading.Thread(target=srv.serve_forever, args=(0.02,), daemon=True)
        thread.start()
        try:
            client = HduSpeechClient(host, srv.server_port).for_site(cfg)
            assert client.prepare_queue_call_audio(CALL, win.label, hint, raw)
        finally:
            srv.shutdown()
            thread.join(timeout=2)
    expected = "请 A 1 0 9 号办理人前往 12号窗口" + ("，前方左侧。" if hint.strip() else "。")
    assert seen == [expected, expected]
