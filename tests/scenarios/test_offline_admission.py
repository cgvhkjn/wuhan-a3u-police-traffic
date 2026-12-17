"""P1-2：真实适配器、内存 RPC。所有硬件及资产请求都由同一个替身截获。"""

import pytest

from adapters import AimDKRpcClient, HduSpeechClient, RpcResponse, build_adapters_from_site_config
from contracts.models import HallQueryRequest
from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config
from tests.fakes.in_memory_ports import (
    FakeAuditLogPort,
    FakeHallKnowledgePort,
    FakeQueueCallPort,
    FakeSignalSourcePort,
)
from tests.scenarios.helpers import APPROVED_ACTIONS_YAML, SITE_1F_RAMP, SITE_8F_HALL


class OfflineRPC:
    def __init__(self, ready):
        self.ready = ready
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
            "health": {"ready": True},
            "ready": {"name": payload.get("name"), "ready": self.ready},
            "queue": {"name": "queue/A001.wav"},
            "hall": {"name": "answer.wav"},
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


def _assemble(cfg, rpc, *, missing=False, host=None):
    client = AimDKRpcClient(transport=rpc)
    assets = None if missing else HduSpeechClient(host or cfg.aimdk.hdu_ip, 9001, client=client)
    bundle = build_adapters_from_site_config(cfg, rpc_client=client, offline_speech_port=assets)
    ports = bundle.as_orchestrator_kwargs()
    ports["signal_port"] = FakeSignalSourcePort()
    audit = FakeAuditLogPort()
    queue = FakeQueueCallPort()
    orch = MissionOrchestrator(
        cfg,
        load_approved_actions(APPROVED_ACTIONS_YAML),
        **ports,
        audit_port=audit,
        hall_kb_port=FakeHallKnowledgePort(),
        queue_port=queue,
    )
    return orch, audit, queue


def test_missing_port_cannot_pass_offline_startup(hardware):
    rpc = OfflineRPC(True)
    try:
        orch, _, _ = _assemble(hardware, rpc, missing=True)
    except ValueError as exc:
        assert any(word in str(exc).lower() for word in ("离线", "语音", "offline", "hdu"))
    else:
        report = orch.run_self_check(900, "qa")
        assert not report.passed, report.checks
    assert not rpc.unexpected and not rpc.motion and not rpc.media


def test_missing_clip_must_not_start_motion(hardware):
    # HDU 健康，但当前动作指定的音频文件无法核验。
    rpc = OfflineRPC(False)
    orch, audit, _ = _assemble(hardware, rpc)
    if orch.run_self_check(900, "qa").passed:
        assert not orch.handle_traffic_publicity_step(1000).executed
        assert audit.order[-1].result != "EXECUTED"
    assert not rpc.unexpected and not rpc.media
    assert not rpc.motion, "已知缺少必需音频时不应只发动作"


def test_mismatched_asset_host_rejected(hardware):
    rpc = OfflineRPC(True)
    other = "127.0.0.2" if hardware.aimdk.hdu_ip != "127.0.0.2" else "127.0.0.3"
    with pytest.raises(ValueError, match="HDU"):
        _assemble(hardware, rpc, host=other)
    assert not rpc.motion and not rpc.media


@pytest.mark.parametrize("business", ["publicity", "hall", "queue", "muted_hall", "muted_queue"])
def test_offline_receipt_and_display_only(hardware, business):
    muted = business.startswith("muted_")
    cfg = hardware.model_copy(update={"hall_audio_muted": muted})
    rpc = OfflineRPC(True)
    orch, audit, queue = _assemble(cfg, rpc)
    assert orch.run_self_check(900, "qa").passed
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
        expected = "CALLED", "queue/A001.wav"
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
