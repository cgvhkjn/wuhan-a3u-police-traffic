"""P1-2：真实适配器、内存 RPC。所有硬件及资产请求都由同一个替身截获。"""

import json
import re
from concurrent.futures import ThreadPoolExecutor
from inspect import signature
from io import BytesIO
from threading import Event
from unittest.mock import patch
from uuid import uuid4

import pytest

from adapters import (
    AimDKRpcClient,
    HduSpeechClient,
    OfflineSpeechAdapter,
    RpcResponse,
    build_adapters_from_site_config,
    hdu_speech,
)
from contracts.models import HallQueryRequest, HallQueryResult, SceneMode
from hall_service.knowledge_base import ApprovedKnowledgeBase, KnowledgeDoc
from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config
from orchestrator.runtime import OrchestratorSupervisor
from tests.fakes.in_memory_ports import (
    FakeAuditLogPort,
    FakeHallKnowledgePort,
    FakeQueueCallPort,
    FakeSignalSourcePort,
)
from tests.scenarios.helpers import APPROVED_ACTIONS_YAML, SITE_1F_RAMP, SITE_8F_HALL


class OfflineRPC:
    def __init__(self):
        self.motion = []
        self.media = []
        self.unexpected = []

    def __call__(self, method, url, payload, timeout):
        route = url.rsplit("/", 1)[-1]
        responses = {
            "GetAlertList": {"data": {"alerts": []}},
            "GetAction": {"info": {"current_action": "MotionControlAction_MOTION"}},
            "ActionGetState": {"state": "PncServiceState_IDLE"},
            "GetAudioStatus": {"tts_status": "STOP"},
            "SendMotionCommand": {"state": "CommonState_SUCCESS"},
            "PlayMediaFile": {"is_sucess": True, "trace_id": payload.get("trace_id")},
        }
        if route not in responses:
            self.unexpected.append(route)
            return RpcResponse(False, 404)
        if route == "SendMotionCommand" and not payload.get("cmd_reset"):
            self.motion.append(payload["motion_id"])
        if route == "PlayMediaFile":
            self.media.append(payload)
        return RpcResponse(True, 200, responses[route])


@pytest.fixture(params=[SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def hardware(request):
    site = load_site_config(request.param)
    assert site.network_mode == "offline_lan" and site.prefer_offline_audio
    return site.model_copy(update={"mode": "hardware"})


def _hardware_supervisor(orch):
    return OrchestratorSupervisor(orch, now_ms_fn=lambda: 900)


@pytest.fixture
def start_hardware(request):
    """只启动使用内存传输的监督器。无论断言结果如何，都要停止后台线程。"""
    def start(orch):
        supervisor = _hardware_supervisor(orch)
        request.addfinalizer(supervisor.stop)
        report = supervisor.start()
        assert report.passed, report.details
        assert supervisor.is_running
        assert callable(getattr(orch, "get_business_readiness", None)), (
            "监督器已启动，但编排缺少 get_business_readiness，无法验证业务准入"
        )
        assert orch.get_business_readiness() == (True, {})

    return start


class _SiteKnowledge(FakeHallKnowledgePort):
    """仅在内存中登记本站测试条目，默认对应替身的换证答复。"""

    def __init__(self, site_id, doc_ids=("KB_DL_RENEW_01",)):
        self.site_id = site_id
        self._doc_ids = tuple(doc_ids)

    def supports_site(self, site_id):
        return bool(self.site_id) and site_id == self.site_id

    def site_doc_count(self, site_id):
        return len(self._doc_ids) if self.supports_site(site_id) else 0

    def health_check(self):
        return self.site_doc_count(self.site_id) > 0


def _assemble(cfg, rpc, *, missing=False, host=None, knowledge=None, placeholders=False):
    client = AimDKRpcClient(transport=rpc)
    assets = None if missing else HduSpeechClient(host or cfg.aimdk.hdu_ip, 9001, client=client)
    bundle = build_adapters_from_site_config(cfg, rpc_client=client, offline_speech_port=assets)
    ports = bundle.as_orchestrator_kwargs()
    ports["signal_port"] = FakeSignalSourcePort()
    audit = FakeAuditLogPort()
    queue = FakeQueueCallPort()
    actions = load_approved_actions(APPROVED_ACTIONS_YAML)
    if not placeholders:
        # 仅在内存正例中构造测试动作，不改变原 YAML，也不替代现场审批。
        actions = {
            key: unit.model_copy(update={"approved_by": "TEST_ONLY_IN_MEMORY"})
            for key, unit in actions.items()
        }
    if knowledge is None:
        knowledge = _SiteKnowledge(cfg.site_id)
    orch = MissionOrchestrator(
        cfg,
        actions,
        **ports,
        audit_port=audit,
        hall_kb_port=knowledge,
        queue_port=queue,
    )
    return orch, audit, queue


def test_missing_port_cannot_pass_offline_startup(hardware):
    rpc = OfflineRPC()
    try:
        orch, _, _ = _assemble(hardware, rpc, missing=True)
    except ValueError as exc:
        assert any(word in str(exc).lower() for word in ("离线", "语音", "offline", "hdu"))
    else:
        report = orch.run_self_check(900, "qa")
        assert "offline_capability" in report.checks, (
            f"{hardware.site_id} 缺少离线端口时，自检缺少 offline_capability 检查项，"
            f"passed={report.passed}，已有检查项={sorted(report.checks)}"
        )
        assert report.passed is False, report.details
        assert report.checks["offline_capability"] is False, report.details
    assert not rpc.unexpected and not rpc.motion and not rpc.media


@pytest.mark.parametrize("gate", ["approved_actions", "safety_monitor", "formal_hall_kb"])
def test_hardware_gate_blocks_dispatch(hardware, gate):
    rpc = SiteRPC(hardware)
    kb = ApprovedKnowledgeBase([], site_id=hardware.site_id) if gate == "formal_hall_kb" else None
    orch, _, _ = _assemble(hardware, rpc, knowledge=kb, placeholders=gate == "approved_actions")
    supervisor = None if gate == "safety_monitor" else _hardware_supervisor(orch)
    try:
        # 只有缺主管反例直接自检，其余通过主管的启动流程隔离待测门禁。
        report = supervisor.start() if supervisor is not None else orch.run_self_check(900, "qa")
        assert not report.passed
        assert supervisor is None or not supervisor.is_running
        assert {k for k, ok in report.checks.items() if not ok} == {gate}, report.details
        assert orch.scene == SceneMode.FAULT
        with pytest.raises(RuntimeError):
            orch.handle_traffic_publicity_step(1000)
        assert not rpc.motion and not rpc.media and not rpc.unexpected
    finally:
        if supervisor:
            supervisor.stop()


def test_missing_clip_must_not_start_motion(hardware, start_hardware):
    # 先证明自检通过且文件存在，再移除素材，确保业务预检确实执行。
    rpc = SiteRPC(hardware)
    orch, audit, _ = _assemble(hardware, rpc)
    start_hardware(orch)
    assert rpc.assets.media_ready(PUBLICITY)
    rpc.assets.unavailable.add(PUBLICITY)
    rpc.calls.clear()
    assert not orch.handle_traffic_publicity_step(1000).executed
    assert any(r == "ready" and p["name"] == PUBLICITY for r, p in rpc.calls)
    assert audit.order[-1].result != "EXECUTED"
    assert not rpc.unexpected and not rpc.media and not rpc.motion


def test_mismatched_asset_host_rejected(hardware):
    rpc = OfflineRPC()
    other = "127.0.0.2" if hardware.aimdk.hdu_ip != "127.0.0.2" else "127.0.0.3"
    with pytest.raises(ValueError, match="HDU"):
        _assemble(hardware, rpc, host=other)
    assert not rpc.motion and not rpc.media


@pytest.mark.parametrize("business", ["publicity", "hall", "queue", "muted_hall", "muted_queue"])
def test_offline_receipt_and_display_only(hardware, business, start_hardware):
    muted = business.startswith("muted_")
    # 正例明确登记测试文档及本站回执。缺映射和伪造回执另设拒绝组。
    cfg = hardware.model_copy(
        update={"hall_audio_muted": muted, "hall_doc_audio_map": {"KB_DL_RENEW_01": "answer.wav"}}
    )
    rpc = SiteRPC(cfg)
    orch, audit, queue = _assemble(cfg, rpc)
    start_hardware(orch)
    if business == "publicity":
        assert orch.handle_traffic_publicity_step(1000).executed
        expected = "EXECUTED", "traffic_red_publicity.pcm"
    elif business.endswith("hall"):
        answer = orch.handle_hall_query(HallQueryRequest(query_text="期满换证", timestamp_ms=1000))
        assert not answer.needs_human_review
        expected = "ANSWERED", "answer.wav"
    else:
        record = queue.submit_manual_call("A001", cfg.windows[0].window_id, "qa", 999)
        assert orch.handle_queue_call(1000) == record
        queue_file = ""
        if not muted:
            (call,) = [p for route, p in rpc.calls if route == "queue"]
            assert call["purpose"] == "queue" and call["site_id"] == cfg.site_id
            assert re.fullmatch(r"[0-9a-f]{32}", call["request_id"])
            queue_file = f"queue/call_{call['request_id']}.wav"
        expected = "CALLED", queue_file
    entry = audit.order[-1]
    assert entry.site_id == cfg.site_id and entry.result == expected[0]
    assert not rpc.unexpected and len(rpc.motion) == int(business == "publicity")
    if muted:
        assert entry.metadata["audio_mode"] == "muted_display_only"
        assert not rpc.media and not entry.trace_id
    else:
        (request,) = rpc.media
        assert request["file_name"] == expected[1]
        assert entry.trace_id == request["trace_id"] != ""
        if business == "queue":
            ready = [p for route, p in rpc.calls if route == "ready" and p["name"] == queue_file]
            assert ready and all(
                p["purpose"] == "queue" and p["request_id"] == call["request_id"] for p in ready
            )


PUBLICITY = "traffic_red_publicity.pcm"
FALLBACK = "hall/hall_fallback_human.wav"
DOCS = {"DOC_A": "hall/a.pcm", "DOC_B": "hall/b.pcm"}
REQUEST_ID = "b" * 32


def _site(path):
    return load_site_config(path).model_copy(
        update={
            "mode": "hardware",
            "hall_doc_audio_map": dict(DOCS),
            "hall_fallback_audio_file": FALLBACK,
        }
    )


class MemoryAssets(OfflineSpeechAdapter):
    """仅代替物理文件和合成器，保留文档解析与窗口校验。"""

    def __init__(self, *args, **kwargs):
        # 仅内存回环使用模拟素材。旧版构造器尚未提供此开关。
        if "simulation_only" in signature(OfflineSpeechAdapter).parameters:
            kwargs["simulation_only"] = True
        super().__init__(*args, **kwargs)
        # 只声明物理素材存在。授权仍由真实 HDU 处理器检查，不能依赖其内部 hall 属性。
        self.available = frozenset({PUBLICITY, FALLBACK, "legacy.pcm", *kwargs["doc_audio"].values()})
        self.unavailable = set()
        self.published = set()

    def health_check(self):
        return True

    def media_ready(self, name):
        return name not in self.unavailable and (
            name in self.published or name in self.available
        )

    def _publish(self, pcm, request_id=None):
        # 旧版单参调用由发布端独立命名，不代填调用方或测试预期的请求号。
        if request_id is None:
            request_id = uuid4().hex
        name = f"queue/call_{request_id}.wav"
        self.published.add(name)
        return name


class SiteRPC(OfflineRPC):
    """在内存中向真实 HDU 请求处理器交付 JSON，不监听端口。"""

    def __init__(self, server):
        super().__init__()
        self.calls = []
        self.synthesized = []
        self.replay_errors = []
        assets = MemoryAssets(".", doc_audio=server.hall_doc_audio_map, synthesize=self.synthesize)
        if hasattr(assets, "for_site"):
            assets = assets.for_site(server)
        self.assets = assets
        with patch.object(hdu_speech, "HTTPServer", lambda addr, handler: handler):
            self.handler = hdu_speech.create_hdu_server(
                assets, ("127.0.0.1", 0), server.windows, "127.0.0.1"
            )

    def synthesize(self, text):
        self.synthesized.append(text)
        return bytes(8)

    def post(self, route, payload):
        body = json.dumps(payload).encode()
        request = self.handler.__new__(self.handler)
        request.client_address = ("127.0.0.1", 50000)
        request.rfile = BytesIO(
            f"POST /{route} HTTP/1.0\r\nContent-Length: {len(body)}\r\n\r\n".encode() + body
        )
        request.wfile = BytesIO()
        request.handle_one_request()
        headers, body = request.wfile.getvalue().split(b"\r\n\r\n", 1)
        status = int(headers.split()[1])
        assert status in (200, 400, 403), headers
        return RpcResponse(status == 200, status, json.loads(body) if status == 200 else {})

    def __call__(self, method, url, payload, timeout):
        route = url.rsplit("/", 1)[-1]
        self.calls.append((route, dict(payload)))
        if route in {"health", "ready", "queue", "hall"}:
            try:
                return self.post(route, payload)
            except Exception as exc:
                # RPC 客户端会把传输异常转成失败回执，负例须区分异常与真实拒绝。
                self.replay_errors.append((route, type(exc).__name__))
                raise
        if route in {"StopTTSTraceId", "StopPlay", "SetEmergencyCommand"}:
            return RpcResponse(True, 200, {"is_success": True, "state": "CommonState_SUCCESS"})
        return super().__call__(method, url, payload, timeout)


@pytest.mark.parametrize(
    "same,identified,name,docs,allow",
    [
        (True, True, PUBLICITY, [], True),
        (True, False, PUBLICITY, [], False),
        (False, True, PUBLICITY, [], False),
        (False, False, PUBLICITY, [], False),
        (True, True, DOCS["DOC_A"], ["DOC_A"], True),
        (False, True, DOCS["DOC_A"], ["DOC_A"], False),
        (False, False, "legacy.pcm", [], False),
        (True, True, "legacy.pcm", [], False),
        (True, True, DOCS["DOC_A"], ["DOC_B"], False),
        (True, True, FALLBACK, [], True),
        (True, True, FALLBACK, ["DOC_A"], False),
    ],
    ids=[
        "shared",
        "no-site",
        "wrong-site",
        "remote-no-site",
        "hall",
        "remote-hall",
        "remote-legacy",
        "legacy",
        "wrong-doc",
        "fallback",
        "fallback-with-doc",
    ],
)
def test_hdu_ready_authorization(same, identified, name, docs, allow):
    cfg = _site(SITE_1F_RAMP)
    rpc = SiteRPC(cfg if same else _site(SITE_8F_HALL))
    purpose = {PUBLICITY: "action:traffic_stop_publicity", FALLBACK: "fallback"}.get(name, "answer")
    payload = {"name": name, "docs": docs, "purpose": purpose, "request_id": REQUEST_ID}
    if identified:
        payload["site_id"] = cfg.site_id
    response = rpc.post("ready", payload).data
    if allow:
        assert response.get("ready") is True and response.get("name") == name, response
        assert response.get("site_id") == cfg.site_id and response["request_id"] == REQUEST_ID
        assert response["purpose"] == purpose and response["docs"] == docs
    else:
        assert response.get("ready") is not True, response


@pytest.mark.parametrize("route", ["health", "queue", "hall"])
@pytest.mark.parametrize("identity", ["same", "missing", "wrong"])
def test_hdu_routes_require_site_even_with_identical_windows(route, identity):
    cfg = _site(SITE_1F_RAMP)
    server = _site(SITE_8F_HALL).model_copy(update={"windows": cfg.windows})
    rpc = SiteRPC(server)
    win = cfg.windows[0]
    payload = {
        "health": {"purpose": "health"},
        "queue": {
            "purpose": "queue",
            "ticket": "A001",
            "window": win.window_id,
            "label": win.label,
            "hint": win.direction_hint,
        },
        "hall": {
            "purpose": "answer",
            "docs": ["DOC_A"],
            "selected_doc_id": "DOC_A",
            "matched_doc_ids": ["DOC_A"],
            "needs_human_review": False,
            "offline_audio_file": "",
        },
    }[route]
    payload["request_id"] = REQUEST_ID
    if identity != "missing":
        payload["site_id"] = server.site_id if identity == "same" else cfg.site_id
    reply = rpc.post(route, payload).data
    if identity == "same":
        if route == "health":
            assert reply.get("ready") is True
        else:
            expected = f"queue/call_{REQUEST_ID}.wav" if route == "queue" else DOCS["DOC_A"]
            assert reply.get("name") == expected, reply
        missing = {"site_id", "request_id", "purpose"} - reply.keys()
        assert not missing, (
            f"HDU /{route} 站点 {server.site_id} 回执缺少身份字段 {sorted(missing)}，"
            f"已有字段={sorted(reply)}"
        )
        assert reply["site_id"] == server.site_id
        assert reply["request_id"] == REQUEST_ID
        assert reply["purpose"] == payload["purpose"]
    else:
        assert not reply.get("name") and not reply.get("ready") and not rpc.synthesized, reply


@pytest.mark.parametrize(
    "client,remote",
    [(SITE_1F_RAMP, SITE_8F_HALL), (SITE_8F_HALL, SITE_1F_RAMP)],
    ids=["1f-to-8f", "8f-to-1f"],
)
def test_cross_site_health_blocks_startup(client, remote):
    cfg = _site(client)
    rpc = SiteRPC(_site(remote))
    orch, _, _ = _assemble(cfg, rpc)
    supervisor = _hardware_supervisor(orch)
    try:
        report = supervisor.start()
        assert not report.passed and orch.scene == SceneMode.FAULT
        assert not supervisor.is_running
        assert {k for k, ok in report.checks.items() if not ok} == {"offline_speech"}, report.details
    finally:
        supervisor.stop()
    assert not rpc.unexpected and not rpc.motion and not rpc.media
    assert any(route == "health" for route, _ in rpc.calls)


@pytest.mark.parametrize(
    "ids,explicit,review,selected,expected",
    [
        (["DOC_A"], "", False, "", DOCS["DOC_A"]),
        (["DOC_A"], DOCS["DOC_B"], False, "", ""),
        (["DOC_A"], DOCS["DOC_B"], True, "", FALLBACK),
        (["DOC_A", "DOC_B"], DOCS["DOC_A"], False, "", ""),
        (["DOC_A", "DOC_B"], "", False, "", ""),
        ([], DOCS["DOC_B"], False, "", ""),
        (["DOC_A"], "legacy.pcm", False, "", ""),
        (["DOC_A", "DOC_B"], "", False, "DOC_B", DOCS["DOC_B"]),
        (["DOC_A"], DOCS["DOC_B"], False, "DOC_B", ""),
        (["DOC_A", "DOC_B"], DOCS["DOC_A"], False, "DOC_B", ""),
    ],
    ids=[
        "single",
        "wrong-file",
        "human",
        "ambiguous-explicit",
        "ambiguous",
        "no-doc",
        "legacy",
        "selected-second",
        "outside-candidates",
        "selected-mismatch",
    ],
)
def test_answer_origin_controls_playback(ids, explicit, review, selected, expected, start_hardware):
    cfg = _site(SITE_1F_RAMP)
    rpc = SiteRPC(cfg)
    answer = HallQueryResult(
        answer_text="模拟答复",
        confidence=0.95,
        matched_doc_ids=ids,
        needs_human_review=review,
        offline_audio_file=explicit,
    )
    if selected:
        # 模拟扩展端口，只在有明确来源的组添加字段。旧结果仍走原始类型。
        answer = answer.model_copy(update={"selected_doc_id": selected})
    kb = _SiteKnowledge(cfg.site_id, DOCS)
    orch, audit, _ = _assemble(cfg, rpc, knowledge=kb)
    start_hardware(orch)
    with patch.object(kb, "query_approved_kb", return_value=answer):
        orch.handle_hall_query(HallQueryRequest(query_text="期满换证", timestamp_ms=1000))
    assert not rpc.unexpected and not rpc.motion
    entry = audit.order[-1]
    assert [e["file_name"] for e in rpc.media] == ([expected] if expected else []), rpc.calls
    if expected:
        assert entry.result == ("FALLBACK_HUMAN" if review else "ANSWERED")
        assert entry.trace_id == rpc.media[0]["trace_id"] != ""
        checks = [p for route, p in rpc.calls if route == "ready" and p.get("name") == expected]
        assert checks and all(
            p.get("site_id") == cfg.site_id
            and p.get("docs") == ([] if review else [selected or ids[0]])
            for p in checks
        ), checks
    else:
        assert entry.result != "ANSWERED"  # 拒绝时可保留请求号用于排查，实际播放必须为零。


@pytest.mark.parametrize(
    "local,remote", [(SITE_1F_RAMP, SITE_8F_HALL), (SITE_8F_HALL, SITE_1F_RAMP)], ids=["1f", "8f"]
)
def test_foreign_answer_cannot_use_local_clip(local, remote, start_hardware):
    cfg = _site(local)
    rpc = SiteRPC(cfg)
    kb = _SiteKnowledge(cfg.site_id, DOCS)
    orch, audit, _ = _assemble(cfg, rpc, knowledge=kb)
    start_hardware(orch)
    answer = HallQueryResult(
        answer_text="异站答复", confidence=0.95, matched_doc_ids=["DOC_A"],
        selected_doc_id="DOC_A", offline_audio_file=DOCS["DOC_A"], site_id=_site(remote).site_id,
    )
    with patch.object(kb, "query_approved_kb", return_value=answer) as query:
        served = orch.handle_hall_query(HallQueryRequest(query_text="期满换证", timestamp_ms=1000))
    query.assert_called_once()
    assert served.needs_human_review and "异站答复" not in served.answer_text
    assert not served.selected_doc_id and not rpc.media and not rpc.unexpected
    assert audit.order[-1].metadata["source_verified"] is False


def _reviewed_kb(site_id, *, reviewer="TEST_ONLY", reviewed_on="2026-01-01", scope=None):
    """合成审核记录仅用于内存回放，禁止作为现场签批或 C14 证据。"""
    return ApprovedKnowledgeBase(
        [
            KnowledgeDoc(
                doc_id=k,
                title="示例" + k,
                question="问题" + k,
                answer="回答" + k,
                status="approved",
                approved_by=reviewer,
                approved_at=reviewed_on,
                site_ids=[site_id if scope is None else scope],
                offline_audio_file=name,
            )
            for k, name in DOCS.items()
        ],
        site_id=site_id,
    )


@pytest.mark.parametrize("fault", ["missing-reviewer", "missing-date", "other-site"])
def test_kb_without_local_review_blocks_hardware(fault):
    cfg = _site(SITE_1F_RAMP)
    rpc = SiteRPC(cfg)
    change = {
        "missing-reviewer": {"reviewer": ""},
        "missing-date": {"reviewed_on": ""},
        "other-site": {"scope": _site(SITE_8F_HALL).site_id},
    }[fault]
    kb = _reviewed_kb(cfg.site_id, **change)
    assert kb.site_doc_count(cfg.site_id) == 0
    orch, _, _ = _assemble(cfg, rpc, knowledge=kb)
    supervisor = _hardware_supervisor(orch)
    try:
        report = supervisor.start()
        assert not report.passed and not supervisor.is_running
        assert {k for k, ok in report.checks.items() if not ok} == {"formal_hall_kb"}, report.details
        assert orch.scene == SceneMode.FAULT
        with pytest.raises(RuntimeError):
            orch.handle_traffic_publicity_step(1000)
        assert not rpc.motion and not rpc.media and not rpc.unexpected
    finally:
        supervisor.stop()


@pytest.mark.parametrize("score", [0.25, 0.40, 0.94])
def test_approved_kb_keeps_final_source_separate_from_candidates(score, start_hardware):
    cfg = _site(SITE_1F_RAMP)
    rpc = SiteRPC(cfg)
    kb = _reviewed_kb(cfg.site_id)
    assert kb.site_doc_count(cfg.site_id) == len(DOCS)
    req = HallQueryRequest(query_text="期满换证", timestamp_ms=1000)
    orch, audit, _ = _assemble(cfg, rpc, knowledge=kb)
    start_hardware(orch)
    with patch.object(kb._scorer, "score_all", return_value=({"DOC_A": 0.95, "DOC_B": score}, {})):
        result = kb.query_approved_kb(req, threshold=0.65)
        served = orch.handle_hall_query(req)
    assert result.matched_doc_ids == (["DOC_A"] if score < 0.30 else list(DOCS))
    assert result.needs_human_review is (score == 0.94)
    expected = FALLBACK if result.needs_human_review else DOCS["DOC_A"]
    assert not rpc.unexpected and [e["file_name"] for e in rpc.media] == [expected]
    assert audit.order[-1].result == ("FALLBACK_HUMAN" if result.needs_human_review else "ANSWERED")
    meta = audit.order[-1].metadata
    assert meta["docs"] == result.matched_doc_ids
    assert meta["selected_doc_id"] == ("" if result.needs_human_review else "DOC_A")
    # 库绑定站点必须正确。结果站点为可选字段，审计必须原样记录，不能补造。
    assert meta["kb_site_id"] == cfg.site_id and meta["source_verified"] is True
    assert meta["result_site_id"] == served.site_id
    if result.needs_human_review:
        assert served.site_id == cfg.site_id
    else:
        assert served.site_id == result.site_id and served.site_id in ("", cfg.site_id)
        assert served.answer_text == result.answer_text and "回答DOC_A" in served.answer_text
    # 单独通过受控资产端口复核，避免编排器直取显式文件掩盖清单误拒。
    assets = MemoryAssets(".", doc_audio=DOCS)
    if hasattr(assets, "for_site"):
        assets = assets.for_site(cfg)
    resolved = assets.resolve_hall_answer_audio(result)
    actual = (getattr(result, "selected_doc_id", ""), resolved)
    assert actual == ("" if result.needs_human_review else "DOC_A", expected), actual


@pytest.mark.parametrize("fault", ["unmapped", "missing-echo", "wrong-echo"])
def test_untrusted_hall_receipt_cannot_authorize_playback(hardware, fault, start_hardware):
    mapping = {} if fault == "unmapped" else {"KB_DL_RENEW_01": "answer.wav"}
    cfg = hardware.model_copy(update={"hall_doc_audio_map": mapping})
    rpc = SiteRPC(cfg)

    def transport(method, url, payload, timeout):
        response = rpc(method, url, payload, timeout)
        if url.endswith(("/ready", "/hall")):
            if fault == "missing-echo":
                response.data.pop("site_id", None)
            elif fault == "wrong-echo":
                response.data["site_id"] = "other"
        return response

    orch, audit, _ = _assemble(cfg, transport)
    start_hardware(orch)
    orch.handle_hall_query(HallQueryRequest(query_text="期满换证", timestamp_ms=1000))
    assert not rpc.unexpected and not rpc.media and audit.order[-1].result != "ANSWERED"
    if fault != "unmapped":
        assert any(
            route == "hall" or (route == "ready" and p["name"] == "answer.wav")
            for route, p in rpc.calls
        )


@pytest.mark.parametrize("interrupt", ["stop", "estop", "takeover"])
def test_preempted_media_check_has_no_business_side_effects(hardware, interrupt, start_hardware):
    # 只阻塞业务文件第一次核验。即使晚回执为真，旧请求也不能再下发。
    rpc = SiteRPC(hardware)
    entered, release, expired = Event(), Event(), Event()
    armed = False

    def transport(method, url, payload, timeout):
        route = url.rsplit("/", 1)[-1]
        if route in {"StopTTSTraceId", "StopPlay", "SetEmergencyCommand"}:
            return RpcResponse(True, 200, {"is_success": True, "state": "CommonState_SUCCESS"})
        if armed and route == "ready" and payload.get("name") == PUBLICITY and not entered.is_set():
            entered.set()
            if not release.wait(5):
                expired.set()
        return rpc(method, url, payload, timeout)

    orch, audit, _ = _assemble(hardware, transport)
    start_hardware(orch)
    armed = True
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(orch.handle_traffic_publicity_step, 1000)
        try:
            assert entered.wait(3)
            before = (len(rpc.motion), len(rpc.media))
            if interrupt == "stop":
                orch.stop_current_execution("qa", 1001)
                expected = SceneMode.PAUSED
            elif interrupt == "estop":
                orch.trigger_estop("核验期间急停", 1001, operator_id="qa")
                expected = SceneMode.ESTOP
            else:
                orch.takeover_manual("qa", "核验期间接管", 1001)
                expected = SceneMode.MANUAL_OVERRIDE
            assert orch.scene == expected
        finally:
            release.set()
        try:
            result = future.result(timeout=5)
        except RuntimeError:
            pass
        else:
            assert not result.executed
    assert not expired.is_set() and not rpc.unexpected
    assert orch.scene == expected and not any(e.result == "EXECUTED" for e in audit.order)
    assert before == (0, 0) and not rpc.motion and not rpc.media, (before, rpc.motion, rpc.media)


@pytest.mark.parametrize("fault", ["timeout", "non-bool", "mismatch", "wrong-site", "missing"])
def test_muted_hall_cannot_bypass_publicity_preflight(hardware, fault, start_hardware):
    cfg = hardware.model_copy(update={"hall_audio_muted": True})
    rpc = SiteRPC(cfg)
    checks = []

    def transport(method, url, payload, timeout):
        if url.endswith("/ready") and payload.get("name") == PUBLICITY:
            checks.append(payload)
            if fault == "timeout":
                return RpcResponse(False, 504)
            fields = {
                "non-bool": {"ready": "true"},
                "mismatch": {"name": "other.pcm"},
                "wrong-site": {"site_id": "other"},
                "missing": {"ready": False},
            }
            data = rpc(method, url, payload, timeout).data
            assert data["ready"] is True
            return RpcResponse(True, 200, {**data, **fields[fault]})
        return rpc(method, url, payload, timeout)

    orch, audit, _ = _assemble(cfg, transport)
    start_hardware(orch)
    decision = orch.handle_traffic_publicity_step(1000)
    assert not decision.executed and audit.order[-1].result != "EXECUTED"
    assert checks and not rpc.unexpected and not rpc.motion and not rpc.media, (
        checks,
        rpc.motion,
        rpc.media,
    )


@pytest.mark.parametrize(
    "echo,route",
    [
        (echo, route)
        for echo in ("same", "missing", "wrong", "request_id", "purpose", "no-id", "no-purpose")
        for route in ("health", "ready", "queue", "hall")
    ] + [
        ("name", "queue"), ("docs", "ready"),
        ("selected_doc_id", "hall"), ("docs", "hall"),
    ],
)
def test_client_validates_hdu_identity_in_both_directions(route, echo):
    cfg = _site(SITE_1F_RAMP)
    requests = []
    original_replies = []
    server = SiteRPC(cfg)

    def transport(method, url, payload, timeout):
        requests.append((url.rsplit("/", 1)[-1], dict(payload)))
        reply = server.post(requests[-1][0], payload).data
        # 在 RPC 外核对篡改前的正例，避免传输层捕获异常导致反例误通过。
        original_replies.append(dict(reply))
        # 畸形正例原样交回，避免篡改工具自己抛错并被 RPC 层吞掉。
        required = {"site_id", "request_id", "purpose"}
        if not required.issubset(payload) or not required.issubset(reply):
            return RpcResponse(True, 200, reply)
        if echo == "missing":
            reply.pop("site_id")
        elif echo == "wrong":
            reply["site_id"] = "other"
        elif echo == "no-id":
            reply.pop("request_id")
        elif echo == "no-purpose":
            reply.pop("purpose")
        elif echo != "same":
            wrong_id = "0" * 32 if payload["request_id"] != "0" * 32 else "1" * 32
            reply[echo] = {
                "name": f"queue/call_{wrong_id}.wav",
                "request_id": wrong_id,
                "purpose": "fallback",
                "selected_doc_id": "DOC_B",
                "docs": ["DOC_B"],
            }[echo]
        return RpcResponse(True, 200, reply)

    client = HduSpeechClient(cfg.aimdk.hdu_ip, 9001, client=AimDKRpcClient(transport=transport))
    if hasattr(client, "for_site"):
        client = client.for_site(cfg)
    if route == "health":
        result = client.health_check()
    elif route == "ready":
        result = client.media_ready(PUBLICITY)
    elif route == "queue":
        win = cfg.windows[0]
        record = FakeQueueCallPort().submit_manual_call("A001", win.window_id, "qa", 999)
        result = client.prepare_queue_call_audio(record, win.label, win.direction_hint, "")
    else:
        result = client.resolve_hall_answer_audio(
            HallQueryResult(answer_text="测试答复", confidence=0.9, matched_doc_ids=["DOC_A"])
        )
    assert len(requests) == 1, (route, "请求次数", len(requests))
    (called,) = requests
    assert not server.replay_errors, server.replay_errors
    assert len(original_replies) == 1, (route, "回执次数", len(original_replies))
    (reply,) = original_replies
    for side, data in (("请求", called[1]), ("原始回执", reply)):
        missing = {"site_id", "request_id", "purpose"} - data.keys()
        assert not missing, (route, side, "缺少身份字段", sorted(missing))
    request_id = called[1]["request_id"]
    assert isinstance(request_id, str) and re.fullmatch(r"[0-9a-f]{32}", request_id)
    assert reply["site_id"] == cfg.site_id and reply["request_id"] == request_id
    assert reply["purpose"] == called[1]["purpose"]
    expected = {
        "health": True,
        "ready": True,
        "queue": f"queue/call_{request_id}.wav",
        "hall": DOCS["DOC_A"],
    }[route]
    if expected is True:
        assert reply["ready"] is True
    else:
        assert reply["name"] == expected
    assert result == (expected if echo == "same" else (False if expected is True else "")), (
        called,
        result,
    )
    assert called[0] == route and called[1].get("site_id") == cfg.site_id, called
    if route == "queue":
        assert called[1]["purpose"] == "queue"
    elif route == "ready":
        assert called[1]["purpose"] == "action:traffic_stop_publicity"
        assert called[1]["docs"] == []
    elif route == "hall":
        assert called[1]["docs"] == ["DOC_A"] and called[1]["selected_doc_id"] == "DOC_A"


def test_unregistered_legacy_file_rejected_at_both_checks():
    cfg = _site(SITE_1F_RAMP)
    rpc = SiteRPC(_site(SITE_8F_HALL))
    client = AimDKRpcClient(transport=rpc)
    assets = HduSpeechClient(cfg.aimdk.hdu_ip, 9001, client=client)
    bundle = build_adapters_from_site_config(cfg, rpc_client=client, offline_speech_port=assets)
    audio = bundle.audio_port
    assert rpc.assets.media_ready("legacy.pcm") is True
    check = getattr(audio, "media_ready", bundle.offline_speech_port.media_ready)
    ready = check("legacy.pcm")
    played, _ = audio.play_media_file("legacy.pcm", "hall_qa_probe")
    assert not rpc.unexpected
    assert not rpc.replay_errors, rpc.replay_errors
    assert ready is False and not played and not rpc.media, (ready, played, rpc.media)
