"""音频最终提交、素材完整性和多实例轮询回归，只用本机模拟端口。"""

import hashlib
import threading
import wave
from concurrent.futures import ThreadPoolExecutor

import pytest

from adapters import A3UAudioAdapter, AimDKRpcClient, RpcResponse, SimAudioAdapter
from adapters import (
    A3UNavAdapter, A3USafetyAdapter, HduSpeechClient, OfflineSpeechAdapter,
    build_adapters_from_site_config,
)
from orchestrator.config_loader import load_approved_actions
from tests.scenarios.helpers import APPROVED_ACTIONS_YAML, build_scenario_orchestrator
from tests.unit.test_adapters_offline_admission import (
    RED, SITES, _answer, _config, _loopback, _prepare_ticket, _rpc,
)

STOP = "traffic_stop_publicity"
GREEN = "traffic_green_publicity.pcm"


@pytest.mark.parametrize("sim", [True, False])
@pytest.mark.parametrize("case", ["control", "estop", "manual", "failed", "trace"])
def test_stop_invalidates_inflight_file_check(sim, case):
    """通过编排入口触发急停和接管，直接统计旧请求是否实际进入传输。"""
    entered, release = threading.Event(), threading.Event()
    ops = []

    def check(name):
        entered.set()
        return release.wait(5)

    def transport(method, url, payload, timeout):
        ops.append(url.rsplit("/", 1)[-1])
        return RpcResponse(True, 200, {
            "is_success": case != "failed", "trace_id": payload.get("trace_id", ""),
        })

    audio = SimAudioAdapter(media_ready=check) if sim else A3UAudioAdapter(
        rpc_client=AimDKRpcClient(transport=transport), media_ready=check, tts_online=False,
    )
    orch, _ = build_scenario_orchestrator(port_overrides={"audio": audio})
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(orch.executor.speak_only, "模拟", "traffic_red_publicity.pcm", False)
        try:
            assert entered.wait(2)
            if case == "estop":
                orch.trigger_estop("模拟", 11000, "op")
            elif case == "manual":
                orch.takeover_manual("op", "模拟", 11000)
            elif case == "failed":
                if sim:
                    audio.healthy = False
                assert not audio.stop_hal_audio()
                if sim:
                    audio.healthy = True
            elif case == "trace":
                assert audio.stop_tts("previous")
        finally:
            release.set()
        assert future.result(timeout=3)[0] is (case == "control")
    count = len(audio.media_history) if sim else ops.count("PlayMediaFile")
    assert count == int(case == "control")
    if case == "trace":
        assert audio.play_media_file("traffic_red_publicity.pcm", "fresh")[0]


@pytest.mark.parametrize("online", [False, True])
@pytest.mark.parametrize("cancel", ["stop", "estop", "manual", "control"])
def test_last_ready_barrier(tmp_path, online, cancel):
    """主控实际走回环。离线第二次核验，在线拒绝后第一次核验，均须允许抢占。"""
    cfg = _config(SITES[0])
    cfg.aimdk.hdu_ip = "127.0.0.1"
    cfg.prefer_offline_audio = not online
    if online:
        cfg.network_mode = "online_lan"
    entered, release = threading.Event(), threading.Event()
    log = []
    (tmp_path / RED).write_bytes(bytes(16))
    assets = OfflineSpeechAdapter(tmp_path, simulation_only=True)
    http = AimDKRpcClient()

    def transport(method, url, payload, timeout):
        op = url.rsplit("/", 1)[-1]
        if op == "SendMotionCommand":
            op = "reset" if payload["cmd_reset"] else "motion"
        log.append(op)
        if op == "ready":
            if "motion" in log:
                entered.set()
                assert release.wait(5)
            return http.post_json(url, payload)
        return RpcResponse(True, 200, {
            "state": "CommonState_SUCCESS", "is_success": op != "PlayTTS",
            "trace_id": payload.get("trace_id", ""),
        })

    rpc = AimDKRpcClient(transport=transport)
    with _loopback(assets, cfg) as (_, base):
        remote = HduSpeechClient("127.0.0.1", int(base.rsplit(":", 1)[1]), client=rpc)
        bundle = build_adapters_from_site_config(cfg, rpc_client=rpc, offline_speech_port=remote)
        orch, _ = build_scenario_orchestrator(port_overrides={
            "motion": bundle.motion_port, "audio": bundle.audio_port,
        })
        orch.executor._prefer_offline = not online
        unit = load_approved_actions(APPROVED_ACTIONS_YAML)[STOP]
        with ThreadPoolExecutor(max_workers=1) as pool:
            result = pool.submit(orch.executor.execute_unit, unit, online)
            try:
                assert entered.wait(3)
                seq = ["motion", "PlayTTS", "ready"] if online else ["ready", "motion", "ready"]
                assert log == seq
                if cancel == "estop":
                    orch.trigger_estop("模拟", 11000, "op")
                elif cancel == "manual":
                    orch.takeover_manual("op", "模拟", 11000)
                elif cancel == "stop":
                    orch.executor.stop_immediately()
                log.append("returned")
            finally:
                release.set()
            receipt = result.result(timeout=3)
    assert receipt.motion_accepted
    assert receipt.audio_accepted is (cancel == "control")
    assert log.count("PlayMediaFile") == int(cancel == "control")
    if cancel != "control":
        assert log.index("StopPlay") < log.index("returned")


@pytest.mark.parametrize("sent", [False, True])
def test_submit_boundary_and_late_receipt(sent):
    """区分提交前取消与在途迟到，补停只依据设备追踪号的真实回执。"""
    entered, release = threading.Event(), threading.Event()
    log = []

    def pause():
        entered.set()
        assert release.wait(4)

    class Client(AimDKRpcClient):
        def post_guarded(self, url, payload, commit):
            if not sent:
                pause()
            return super().post_guarded(url, payload, commit)

    def transport(method, url, payload, timeout):
        log.append(url.split("/")[-1])
        if log[-1] == "PlayMediaFile":
            pause()
        return RpcResponse(True, 200, {"is_success": True, "trace_id": "actual"})

    audio = A3UAudioAdapter(rpc_client=Client(transport=transport), media_ready=lambda _: True)
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(audio.play_media_file, RED, "old")
        try:
            assert entered.wait(2)
            assert audio.stop_hal_audio()
        finally:
            release.set()
        if sent:
            assert result.result() == (True, "actual")
            assert audio.stop_tts("actual")
            assert log == ["PlayMediaFile", "StopPlay", "StopTTSTraceId"]
        else:
            assert result.result() == (False, "old")
            assert log == ["StopPlay"]


@pytest.mark.parametrize("kind,delay", [
    (A3UAudioAdapter, 1.25), (A3UNavAdapter, 1.25), (A3USafetyAdapter, 5),
])
def test_concurrent_poll_rebuild_and_failure(kind, delay):
    """两实例并发、失败重试、回拨和实例重建共用同一服务的频控。"""
    times = []
    now = 0
    barrier = threading.Barrier(2)

    def transport(*args):
        times.append(now)
        return RpcResponse(False, 0)

    def instance():
        return kind(rpc_client=AimDKRpcClient(transport=transport), monotonic_fn=lambda: now)

    def run(port):
        barrier.wait(timeout=2)
        port.health_check()

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(run, [instance(), instance()]))
    for now in (-1, 0, 1, delay - 0.001, delay, delay):
        instance().health_check()
    assert times == [0, delay]


def _reviewed(root, cfg, version="v1"):
    return OfflineSpeechAdapter(
        root, reviewed_sha256={RED: hashlib.sha256(bytes(16)).hexdigest()},
        expected_version="v1", inventory_version=version, inventory_site=cfg.site_id,
    )


@pytest.mark.parametrize("defect", ["missing", "mismatch", "delete", "replace", "control"])
def test_action_preflight_and_damage(tmp_path, defect):
    """错动作不得提交，已受理后删除或等长替换不得播报，保留动作回执供补停。"""
    cfg = _config(SITES[0])
    cfg.hall_audio_muted = True
    calls = []
    path = tmp_path / RED
    if defect != "missing":
        path.write_bytes(bytes(16))
    (tmp_path / GREEN).write_bytes(bytes(16))
    assets = _reviewed(tmp_path, cfg)
    if defect == "mismatch":
        assets = OfflineSpeechAdapter(tmp_path, simulation_only=True)
    client = _rpc(calls)
    resets = []
    send = client.post_json

    def record(url, payload):
        if url.endswith("/SendMotionCommand"):
            resets.append(payload["cmd_reset"])
        return send(url, payload)

    client.post_json = record
    bundle = build_adapters_from_site_config(
        cfg, rpc_client=client, offline_speech_port=assets,
    )
    audio = bundle.audio_port
    assert not audio.action_media_ready(STOP, GREEN)
    assert not audio.play_media_file(RED, STOP + "_fake")[0]
    assert not audio.play_hal_file(RED, channels=1, samplerate=16000)
    unit = load_approved_actions(APPROVED_ACTIONS_YAML)[STOP]
    if defect == "mismatch":
        unit = unit.model_copy(update={"offline_audio_file": GREEN})
    motion = bundle.motion_port
    original = motion.play_motion

    def play(**kwargs):
        accepted = original(**kwargs)
        if defect == "delete":
            path.unlink()
        if defect == "replace":
            path.write_bytes(bytes([1]) * 16)
        return accepted

    motion.play_motion = play
    orch, _ = build_scenario_orchestrator(port_overrides={"motion": motion, "audio": audio})
    receipt = orch.executor.execute_unit(unit)
    started = defect not in ("missing", "mismatch")
    assert receipt.motion_accepted is started
    assert receipt.audio_accepted is (defect == "control")
    expected = [False] if started else []
    if hasattr(receipt, "compensation_reset_ok") and defect in ("delete", "replace"):
        assert receipt.compensation_reset_ok is True
        expected.append(True)
    assert resets == expected
    assert calls.count("SendMotionCommand") == len(expected)
    assert calls.count("PlayMediaFile") == int(defect == "control")


def test_inventory_version_site_and_wav(tmp_path):
    """即使大小相同，错误版本、站点、采样和损坏的 WAV 头也应被拒。"""
    cfg = _config(SITES[0])
    (tmp_path / RED).write_bytes(bytes(16))
    assert not OfflineSpeechAdapter(tmp_path).for_site(cfg).media_ready(RED)
    assert not _reviewed(tmp_path, cfg, "old").for_site(cfg).media_ready(RED)
    assert not _reviewed(tmp_path, cfg).for_site(_config(SITES[1])).media_ready(RED)
    path = tmp_path / "sample.wav"
    with wave.open(str(path), "wb") as output:
        output.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
        output.writeframes(bytes(16))
    raw = path.read_bytes()
    local = OfflineSpeechAdapter(tmp_path, simulation_only=True)
    assert local.media_ready(path.name)
    for broken in (raw[:-2], raw[:28] + bytes(4) + raw[32:], raw[:4] + bytes(4) + raw[8:]):
        path.write_bytes(broken)
        assert not local.media_ready(path.name)


@pytest.mark.parametrize("key", ["site_id", "purpose", "request_id"])
@pytest.mark.parametrize("value", [None, "", "wrong"])
def test_hdu_incomplete_reply(key, value):
    """其余字段均有效时，四个端点逐一核验请求回显。"""
    cfg = _config(SITES[0])
    cfg.hall_doc_audio_map = {"A": "a.pcm"}
    seen = []

    def transport(method, url, payload, timeout):
        route = url.split("/")[-1]
        seen.append(route)
        data = dict(payload, ready=True)
        if route == "queue":
            data["name"] = f'queue/call_{payload["request_id"]}.wav'
        if route == "hall":
            data["name"] = "a.pcm"
        if value is None:
            del data[key]
        else:
            data[key] = value
        return RpcResponse(True, 200, data)

    rpc = AimDKRpcClient(transport=transport)
    port = HduSpeechClient("127.0.0.1", 12000, client=rpc).for_site(cfg)
    assert not port.health_check()
    assert not port.media_ready(RED)
    assert not port.resolve_hall_answer_audio(_answer("A"))
    assert not _prepare_ticket(port, cfg.windows[0])
    assert seen == ["health", "ready", "hall", "queue"]


def test_queue_request_name_replay_and_corruption(tmp_path):
    """回环实测票号不进入文件名，重复请求不制备，等长替换不得通过。"""
    cfg = _config(SITES[0])
    win = cfg.windows[0]
    assets = OfflineSpeechAdapter(tmp_path, simulation_only=True, synthesize=lambda _: bytes(16))
    rpc = AimDKRpcClient()
    with _loopback(assets, cfg) as (remote, base):
        payload = {
            "site_id": cfg.site_id, "request_id": "d" * 32, "purpose": "queue",
            "ticket": "A109", "window": win.window_id, "label": win.label,
            "hint": win.direction_hint,
        }
        for field in ("purpose", "site_id", "request_id"):
            bad = dict(payload)
            del bad[field]
            assert not rpc.post_json(base + "/queue", bad).data["name"]
        reply = rpc.post_json(base + "/queue", payload).data
        assert reply["name"] == "queue/call_" + "d" * 32 + ".wav"
        assert not rpc.post_json(base + "/queue", payload).data["name"]
        port = remote.for_site(cfg)
        name = _prepare_ticket(port, win)
        assert name == f"queue/call_{port.hall.call_id(name)}.wav"
        assert port.media_ready(name)
        path = tmp_path / name
        path.write_bytes(path.read_bytes()[:-2] + bytes([1, 2]))
        assert not port.media_ready(name)


def test_rejected_online_request_cannot_cross_stop():
    """在线明确拒绝与离线回退入口之间发生停止，也不能放行旧请求。"""
    ops = []

    def transport(method, url, payload, timeout):
        ops.append(url.split("/")[-1])
        return RpcResponse(True, 200, {"is_success": ops[-1] != "PlayTTS"})

    audio = A3UAudioAdapter(
        rpc_client=AimDKRpcClient(transport=transport), media_ready=lambda _: True,
    )
    assert audio.play_tts("测试", "before") == (False, "before")
    assert audio.stop_hal_audio()
    assert not audio.play_media_file(RED, "before")[0]
    assert ops == ["PlayTTS", "StopPlay"]


def test_hall_trace_cannot_grant_or_replay(tmp_path):
    """即使追踪号伪装成合法问答，也必须先核验来源，且只允许播放一次。"""
    cfg = _config(SITES[1])
    cfg.hall_doc_audio_map = {"A": "a.pcm", "B": "a.pcm"}
    (tmp_path / "a.pcm").write_bytes(bytes(16))
    calls = []
    bundle = build_adapters_from_site_config(
        cfg, rpc_client=_rpc(calls),
        offline_speech_port=OfflineSpeechAdapter(tmp_path, simulation_only=True),
    )
    audio = bundle.audio_port
    port = bundle.offline_speech_port
    result = _answer("A")
    result.matched_doc_ids.append("B")
    assert not port.resolve_hall_answer_audio(result)
    assert not audio.play_media_file("a.pcm", "hall_qa_12345678")[0]
    result.selected_doc_id = "A"
    assert port.resolve_hall_answer_audio(result) == "a.pcm"
    assert audio.play_media_file("a.pcm", "hall_qa_12345678")[0]
    assert not audio.play_media_file("a.pcm", "hall_qa_12345678")[0]
    assert calls == ["PlayMediaFile"]


def test_same_ticket_loopback_late_reply(tmp_path):
    """HDU 已制备首份文件，主控先收到第二次响应后拒绝迟到首份。"""
    cfg = _config(SITES[0])
    assets = OfflineSpeechAdapter(tmp_path, simulation_only=True, synthesize=lambda _: bytes(16))
    entered, release = threading.Event(), threading.Event()
    requests = []
    http = AimDKRpcClient()

    def transport(method, url, payload, timeout):
        response = http.post_json(url, payload)
        if url.endswith("/queue"):
            requests.append(payload["request_id"])
            if len(requests) == 1:
                entered.set()
                assert release.wait(4)
        return response

    with _loopback(assets, cfg) as (_, base):
        rpc = AimDKRpcClient(transport=transport)
        client = HduSpeechClient("127.0.0.1", int(base.rsplit(":", 1)[1]), client=rpc)
        port = client.for_site(cfg)
        with ThreadPoolExecutor(max_workers=1) as pool:
            old = pool.submit(_prepare_ticket, port, cfg.windows[0])
            try:
                assert entered.wait(2)
                new = _prepare_ticket(port, cfg.windows[0])
            finally:
                release.set()
            assert old.result() == ""
        assert len(requests) == len(set(requests)) == 2
        assert new == f"queue/call_{requests[1]}.wav"
        assert not port.media_ready(f"queue/call_{requests[0]}.wav")
        assert port.media_ready(new)


def test_controls_not_subject_to_poll_gate():
    """轮询失败和冷却都不能抑制停音、急停、取消或复位的实际传输。"""
    calls = []

    def transport(method, url, payload, timeout):
        calls.append(url.rsplit("/", 1)[-1])
        return RpcResponse(False, 0)

    rpc = AimDKRpcClient(transport=transport)
    bundle = build_adapters_from_site_config(_config(SITES[0]), rpc_client=rpc)
    for _ in range(2):
        bundle.safety_port.health_check()
        bundle.audio_port.health_check()
        bundle.nav_port.health_check()
        bundle.audio_port.stop_hal_audio()
        bundle.safety_port.trigger_software_estop()
        bundle.nav_port.cancel_task("101")
        bundle.motion_port.reset_motion("mock")
    for op in ("StopPlay", "SetEmergencyCommand", "ActionCancel", "SendMotionCommand"):
        assert calls.count(op) == 2
    assert calls.count("ActionGetState") == calls.count("GetAlertList") == 1


@pytest.mark.parametrize("damage", ["timeout", "missing"])
def test_inflight_unconfirmed_file_no_auto_retry(damage):
    """提交后超时或成功缺号，执行器必须标为未知，禁止自动重发。"""
    log = []

    def transport(method, url, payload, timeout):
        log.append(url.rsplit("/", 1)[-1])
        if damage == "timeout":
            raise TimeoutError
        return RpcResponse(True, 200, {"is_success": True})

    audio = A3UAudioAdapter(
        rpc_client=AimDKRpcClient(transport=transport), media_ready=lambda _: True,
    )
    orch, _ = build_scenario_orchestrator(port_overrides={"audio": audio})
    receipt = orch.executor.execute_unit(load_approved_actions(APPROVED_ACTIONS_YAML)[STOP])
    assert receipt.motion_accepted and not receipt.audio_accepted
    assert receipt.audio_mode == "unconfirmed"
    assert log == ["PlayMediaFile"]


@pytest.mark.parametrize("sim", [False, True])
@pytest.mark.parametrize("stage", ["checking", "checked"])
@pytest.mark.parametrize("interrupt", ["stop", "estop", "manual"])
def test_stop_crosses_preflight(sim, stage, interrupt):
    """预检中和预检已返回到调用方两处暂停，核对最后一跳。"""
    entered, release = threading.Event(), threading.Event()
    calls = []

    def pause():
        entered.set()
        assert release.wait(5)

    def ready(name):
        if stage == "checking":
            pause()
        return True

    audio = SimAudioAdapter(media_ready=ready) if sim else A3UAudioAdapter(
        rpc_client=_rpc(calls), media_ready=ready,
    )
    orch, _ = build_scenario_orchestrator(port_overrides={"audio": audio})

    def run():
        if not audio.media_ready(RED):
            return False
        if stage == "checked":
            pause()
        return audio.play_media_file(RED, "old")[0]

    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(run)
        try:
            assert entered.wait(2)
            if interrupt == "stop":
                orch.executor.stop_immediately()
            elif interrupt == "estop":
                orch.trigger_estop("模拟", 11000, "op")
            else:
                orch.takeover_manual("op", "模拟", 11000)
        finally:
            release.set()
        accepted = old.result(timeout=3)
    assert not (audio.media_history if sim else calls.count("PlayMediaFile"))
    assert not accepted


@pytest.mark.parametrize("interrupt", ["stop", "estop", "manual"])
def test_online_cancel_at_transport_boundary(interrupt):
    """在线请求已经到达适配器，传输尚未提交时停止不能触发离线重播。"""
    entered, release = threading.Event(), threading.Event()
    calls = []

    class Client(AimDKRpcClient):
        def post_guarded(self, url, payload, commit):
            entered.set()
            assert release.wait(4)
            return super().post_guarded(url, payload, commit)

    def transport(method, url, payload, timeout):
        calls.append(url.rsplit("/", 1)[-1])
        return RpcResponse(True, 200, {"is_success": True, "trace_id": "accepted"})

    audio = A3UAudioAdapter(rpc_client=Client(transport=transport), media_ready=lambda _: True)
    orch, _ = build_scenario_orchestrator(port_overrides={"audio": audio})
    orch.executor._prefer_offline = False
    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(orch.executor.speak_only, "模拟", RED, True)
        try:
            assert entered.wait(2)
            if interrupt == "stop":
                orch.executor.stop_immediately()
            elif interrupt == "estop":
                orch.trigger_estop("模拟", 11000, "op")
            else:
                orch.takeover_manual("op", "模拟", 11000)
        finally:
            release.set()
        assert not old.result(timeout=3)[0]
    assert calls == ["StopPlay"]
    assert audio.play_tts("新请求", "fresh") == (True, "accepted")
    assert calls == ["StopPlay", "PlayTTS"]


@pytest.mark.parametrize("site", SITES)
@pytest.mark.parametrize("online", [False, True])
@pytest.mark.parametrize("interrupt", ["stop", "estop", "manual", "control"])
@pytest.mark.parametrize("pause_at", ["authorized", "invoke"])
def test_revocation_after_authorization(site, online, interrupt, pause_at):
    """真实动作执行入口，令已获授权的旧请求在传输接收前暂停。"""
    _exercise_handoff(site, online, interrupt, "custom", pause_at)


@pytest.mark.parametrize("backend", ["httpx", "urllib"])
@pytest.mark.parametrize("online", [False, True])
@pytest.mark.parametrize("interrupt", ["stop", "estop", "manual", "control"])
@pytest.mark.parametrize("pause_at", ["authorized", "invoke"])
def test_http_handoff(backend, online, interrupt, pause_at):
    """纯语音的网络入口使用内存替身，不访问外部服务。"""
    _exercise_handoff(SITES[0], online, interrupt, backend, pause_at)


def _exercise_handoff(site, online, interrupt, backend, pause_at):
    import dis
    import json
    import sys
    from io import BytesIO
    from types import SimpleNamespace

    from adapters.rpc_client import RpcHandoff

    dispatch = RpcHandoff.dispatch.__code__
    last_call = [
        op.offset for op in dis.get_instructions(dispatch) if op.opname.startswith("CALL")
    ][-1]
    armed = False
    entered, release = threading.Event(), threading.Event()
    events = []
    expired = threading.Event()
    target = "PlayTTS" if online and backend != "custom" else "PlayMediaFile"

    def receive(url, payload):
        op = url.rsplit("/", 1)[-1]
        events.append(op)
        return {
            "is_success": not (backend == "custom" and op == "PlayTTS"),
            "trace_id": "actual", "state": "CommonState_SUCCESS",
        }

    def transport(method, url, payload, timeout):
        return RpcResponse(True, 200, receive(url, payload))

    def request(method, url, **kwargs):
        raw = json.dumps(receive(url, kwargs["json"])).encode()
        return SimpleNamespace(status_code=200, content=raw)

    def open_request(req, timeout):
        return BytesIO(json.dumps(receive(req.full_url, json.loads(req.data))).encode())

    if backend == "custom":
        rpc = AimDKRpcClient(transport=transport)
    elif backend == "httpx":
        rpc = AimDKRpcClient(httpx_client=SimpleNamespace(request=request))
    else:
        rpc = AimDKRpcClient()
        rpc._opener = SimpleNamespace(open=open_request)
    audio = A3UAudioAdapter(rpc_client=rpc, media_ready=lambda _: True)
    orch, _ = build_scenario_orchestrator(site, port_overrides={"audio": audio})
    orch.executor._prefer_offline = not online
    unit = load_approved_actions(APPROVED_ACTIONS_YAML)[STOP]

    def trace(frame, event, arg):
        nonlocal armed
        if frame.f_code is dispatch:
            frame.f_trace_opcodes = True
        if (
            event == "return" and frame.f_code.co_name == "commit" and arg is True
            and frame.f_locals.get("url", "").endswith("/" + target)
        ):
            armed = True
        at_call = event == "opcode" and frame.f_code is dispatch and frame.f_lasti == last_call
        if armed and (pause_at == "authorized" or at_call) and not entered.is_set():
            entered.set()
            if not release.wait(4):
                expired.set()
        return trace

    def run():
        previous = sys.gettrace()
        # Python 3.12 在开启追踪时需已有帧请求逐指令事件。
        frame = sys._getframe()
        frame.f_trace_opcodes = True
        sys.settrace(trace)
        try:
            if backend == "custom":
                return orch.executor.execute_unit(unit, online).audio_accepted
            return orch.executor.speak_only("测试", RED, online)[0]
        finally:
            frame.f_trace_opcodes = False
            sys.settrace(previous)

    with ThreadPoolExecutor(max_workers=1) as pool:
        task = pool.submit(run)
        try:
            assert entered.wait(2)
            assert target not in events
            if interrupt == "stop":
                orch.executor.stop_immediately()
            elif interrupt == "estop":
                orch.trigger_estop("模拟", 11000, "op")
            elif interrupt == "manual":
                orch.takeover_manual("op", "模拟", 11000)
            events.append("returned")
        finally:
            release.set()
        accepted = task.result(timeout=3)
    assert not expired.is_set()
    if interrupt != "control":
        assert events.index("StopPlay") < events.index("returned")
    assert events.count(target) == int(interrupt == "control"), events
    assert accepted is (interrupt == "control")
    if online and backend != "custom":
        assert "PlayMediaFile" not in events


@pytest.mark.parametrize("sim", [False, True])
@pytest.mark.parametrize("interrupt", ["stop", "estop", "manual", "control"])
def test_scope_before_online_adapter(sim, interrupt):
    """模拟编排接入请求作用域，暂停在执行器编码文本时，尚未进入音频端口。"""
    entered, release = threading.Event(), threading.Event()
    ops = []

    class Text(str):
        def encode(self, *args, **kwargs):
            entered.set()
            assert release.wait(4)
            return super().encode(*args, **kwargs)

    def transport(method, url, payload, timeout):
        ops.append(url.rsplit("/", 1)[-1])
        return RpcResponse(True, 200, {"is_success": True, "trace_id": "actual"})

    audio = SimAudioAdapter(tts_online=True) if sim else A3UAudioAdapter(
        rpc_client=AimDKRpcClient(transport=transport),
    )
    orch, _ = build_scenario_orchestrator(port_overrides={"audio": audio})
    orch.executor._prefer_offline = False

    def run():
        with audio.playback_scope() as cancelled:
            accepted = orch.executor.speak_only(Text("模拟"), "", True)[0]
            assert cancelled() is (interrupt != "control")
            with audio.playback_scope() as nested:
                assert nested() is cancelled()
        return accepted

    with ThreadPoolExecutor(max_workers=1) as pool:
        old = pool.submit(run)
        try:
            assert entered.wait(2)
            if interrupt == "stop":
                orch.executor.stop_immediately()
            elif interrupt == "estop":
                orch.trigger_estop("模拟", 11000, "op")
            elif interrupt == "manual":
                orch.takeover_manual("op", "模拟", 11000)
        finally:
            release.set()
        assert old.result(timeout=3) is (interrupt == "control")
        count = len(audio.tts_history) if sim else ops.count("PlayTTS")
        assert count == int(interrupt == "control")
        assert pool.submit(audio.play_tts, "新请求", "fresh").result(timeout=3)[0]


@pytest.mark.parametrize("sim", [False, True])
@pytest.mark.parametrize("online", [False, True])
@pytest.mark.parametrize("phase", ["early", "commit", "error", "control"])
def test_orchestrator_cancel_scope(sim, online, phase):
    """不调用停音，单独验证编排取消信号可阻断最终提交，并隔离嵌套请求。"""
    calls = []
    cancelled = threading.Event()

    def check():
        if phase == "error":
            raise RuntimeError("模拟取消状态读取失败")
        return cancelled.is_set()

    def transport(method, url, payload, timeout):
        calls.append(url)
        return RpcResponse(True, 200, {"is_success": True, "trace_id": "actual"})

    def ready(name):
        if phase == "commit":
            cancelled.set()
        return True

    class Text(str):
        def strip(self):
            if phase == "commit":
                cancelled.set()
            return super().strip()

    audio = SimAudioAdapter(tts_online=True, media_ready=ready) if sim else A3UAudioAdapter(
        rpc_client=AimDKRpcClient(transport=transport), media_ready=ready,
    )
    if phase == "early":
        cancelled.set()
    with audio.cancel_scope(check):
        with audio.cancel_scope(lambda: False):
            result = audio.play_tts(Text("测试"), "req") if online else (
                audio.play_media_file(RED, "req")
            )
    if phase == "control":
        assert result[0] is True
    else:
        assert result == (False, "CANCELLED")
    sent = len(audio.tts_history) + len(audio.media_history) if sim else len(calls)
    assert sent == int(phase == "control")
    assert audio.play_tts("下一请求", "next")[0]


def test_cancel_scope_inflight_preserves_reply():
    """一旦传输接收请求，取消不能覆盖实际追踪号。"""
    cancelled = threading.Event()

    def transport(method, url, payload, timeout):
        cancelled.set()
        return RpcResponse(True, 200, {"is_success": True, "trace_id": "actual"})

    audio = A3UAudioAdapter(rpc_client=AimDKRpcClient(transport=transport))
    with audio.cancel_scope(cancelled.is_set):
        assert audio.play_tts("测试", "req") == (True, "actual")
