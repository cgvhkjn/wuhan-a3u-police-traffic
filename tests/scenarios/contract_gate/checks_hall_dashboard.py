"""契约门禁组 A：编排契约层 (src/contracts, src/orchestrator) ↔ 大厅服务与复核看板层 (src/hall_service, src/dashboard)。"""

from __future__ import annotations

import ast
import inspect
import tempfile
import time
from pathlib import Path
from typing import Any

from .models import CheckResult


def run_hall_dashboard_checks(root: Path) -> list[CheckResult]:
    return [
        _check_c01_multisite_kb_hardware_admission(root),
        _check_c02_dashboard_recovery_protocol(root),
        _check_c03_queue_finish_attempt_signature(),
        _check_c04_queue_audit_metadata_ticket_no(root),
        _check_c05_demo_dashboard_motion_audio_chain(root),
        _check_c06_hall_query_result_site_id(),
    ]


def _build_minimal_hardware_orch(
    root: Path,
    db_path: Path,
    *,
    kb: Any,
    site_id: str = "wuhan_jiangan_8f_hall_sim",
) -> tuple[Any, Any]:
    from adapters import (
        AimDKRpcClient,
        HduSpeechClient,
        RpcResponse,
        build_adapters_from_site_config,
    )
    from dashboard.audit_store import SQLiteAuditLogStore
    from hall_service.queue_service import DualSourceQueueService
    from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config
    from orchestrator.runtime import OrchestratorSupervisor

    site_cfg = load_site_config(root / "configs" / "sites" / "jiangan_8f_hall_sim.yaml")
    hw_cfg = site_cfg.model_copy(update={"mode": "hardware", "site_id": site_id})

    def fake_rpc(_method: str, url: str, payload: dict, _timeout: float) -> Any:
        route = url.rsplit("/", 1)[-1]
        if route == "health":
            return RpcResponse(
                True,
                200,
                {
                    "ready": True,
                    "purpose": "health",
                    "site_id": site_id,
                    "request_id": payload.get("request_id", ""),
                },
            )
        table = {
            "GetAlertList": {"data": {"alerts": []}},
            "GetAction": {"info": {"current_action": "MotionControlAction_MOTION"}},
            "ActionGetState": {"state": "PncServiceState_IDLE"},
            "GetAudioStatus": {"tts_status": "TTSStatusType_Stop"},
            "SendMotionCommand": {"state": "CommonState_SUCCESS"},
            "PlayMediaFile": {"is_sucess": True, "trace_id": payload.get("trace_id", "t1")},
        }
        return RpcResponse(True, 200, table.get(route, {}))

    client = AimDKRpcClient(transport=fake_rpc)
    hdu = HduSpeechClient(hw_cfg.aimdk.hdu_ip, 9001, client=client)
    bundle = build_adapters_from_site_config(hw_cfg, rpc_client=client, offline_speech_port=hdu)
    actions = {
        k: u.model_copy(update={"approved_by": "江岸交警车管中队王警官"})
        for k, u in load_approved_actions(root / "configs" / "approved_actions.yaml").items()
    }
    store = SQLiteAuditLogStore(db_path)
    queue = DualSourceQueueService(allowed_windows=[w.window_id for w in hw_cfg.windows])
    orch = MissionOrchestrator(
        config=hw_cfg,
        approved_actions=actions,
        **bundle.as_orchestrator_kwargs(),
        audit_port=store,
        hall_kb_port=kb,
        queue_port=queue,
    )
    sup = OrchestratorSupervisor(orch, now_ms_fn=lambda: 1000)
    return orch, sup


def _check_c01_multisite_kb_hardware_admission(root: Path) -> CheckResult:
    """C01: 多站点未预绑单站 (site_id=None) 正式 ApprovedKnowledgeBase 在 hardware 自检中的准入对齐。"""
    from hall_service.knowledge_base import ApprovedKnowledgeBase, KnowledgeDoc

    doc = KnowledgeDoc(
        doc_id="KB_POL_RENEW_TIME",
        title="驾驶证期满换证时限",
        question="驾驶证期满换证可以提前多久办理",
        answer="期满前九十日内可申请换证。",
        checklist=["身份证明原件"],
        approved_by="江岸交警车管大队李警官",
        approved_at="2026-12-08",
        status="approved",
        site_ids=["wuhan_jiangan_8f_hall_sim"],
    )

    def startup(document: KnowledgeDoc) -> tuple[bool, bool, str]:
        kb = ApprovedKnowledgeBase([document], site_id=None, allow_unscoped=False)
        with tempfile.TemporaryDirectory(prefix="gate_c01_") as tmp_dir:
            orch, sup = _build_minimal_hardware_orch(root, Path(tmp_dir) / "audit.db", kb=kb)
            try:
                report = sup.start()
                # 编排器只向 checks 追加未就绪项。缺少该键本身不能证明执行了知识库门禁。
                rejected = report.checks.get("formal_hall_kb") is False
                reason = report.details.get("formal_hall_kb", "")
                if not report.passed and not reason:
                    reason = str(report.details)
                return report.passed, rejected, reason
            finally:
                sup.stop()
                orch._audit.close()

    valid, blocked, reason = startup(doc)
    other_valid, other_blocked, other_reason = startup(
        doc.model_copy(update={"site_ids": ["qa_other_site"]})
    )
    ok = valid is True and not blocked and other_valid is False and other_blocked
    return CheckResult(
        check_id="C01",
        severity="P0",
        boundary="Orchestrator ↔ HallKnowledgeBase",
        owners=("任玉印", "汪佩琦"),
        title="未预绑定站点的正式知识库 hardware 启动自检（模拟 RPC）",
        passed=ok,
        detail=(
            f"本站自检通过={valid}（{reason or '无拒绝记录'}），"
            f"异站库被知识库门禁拒绝={other_blocked and not other_valid}（{other_reason or '无拒绝记录'}）"
        ),
        files=("src/orchestrator/state_machine.py", "src/hall_service/knowledge_base.py"),
    )


def _recovery_denied(response: Any) -> bool:
    # 路由缺失、服务异常、格式错误或假值 0 均不能算拒绝成功。
    if response.status_code in (400, 401, 403, 409, 422):
        return True
    if response.status_code != 200:
        return False
    body = response.json()
    return isinstance(body, dict) and body.get("recovered") is False


def _forwarded_once(confirm: Any, event: str, operator: str) -> bool:
    if confirm.call_count != 1:
        return False
    kwargs = confirm.call_args.kwargs
    return (
        kwargs.get("operator_id") == operator
        and kwargs.get("event_id") == event
        and type(kwargs.get("now_ms")) is int
        and kwargs["now_ms"] > 0
    )


def _replay_dashboard(orch: Any, rpc: Any, issues: list[str]) -> str:
    from unittest.mock import patch

    from fastapi.testclient import TestClient

    from dashboard.app import create_app

    from .checks_adapters import _is_idle, _latest, _locked, _ros_frame, _staff_record

    credentials = ("staff_01", "test-only")
    app = create_app(
        orchestrator=orch,
        audit_store=orch._audit,
        sync_interval_s=0,
        operator_credentials=credentials,
    )

    def arm() -> str:
        _ros_frame(orch, wired=True)
        orch.poll_safety_monitors(now_ms=int(rpc.now * 1000))
        _ros_frame(orch)
        return orch.pending_recovery_event_id

    # 用真实的上一轮事件作重放凭据，先建立正常恢复的编排对照。
    old = arm()
    if (
        not _locked(orch, old)
        or orch.confirm_recovery(
            operator_id="staff_01", note="模拟上一轮", event_id=old, now_ms=11000
        )
        is not True
        or not _is_idle(orch)
    ):
        issues.append("编排对照未完成硬急停事件绑定与恢复")
        return "路由未执行"
    previous = _latest(orch, "manual_recovery")
    rpc.now += 6
    event = arm()
    if old == event or not _locked(orch, event):
        issues.append("新急停未生成独立事件")
        return "路由未执行"

    with (
        TestClient(app, base_url="https://testserver", raise_server_exceptions=False) as client,
        patch.object(orch, "confirm_recovery", wraps=orch.confirm_recovery) as confirm,
    ):
        url = "/api/recovery"
        body = {"operator_id": "staff_01", "note": "模拟现场确认", "event_id": event}
        anonymous = client.post(url, json=body)
        if anonymous.status_code not in (401, 403) or confirm.called or not _locked(orch, event):
            issues.append("匿名请求未被鉴权层拦截")
        client.auth = credentials
        snapshot = client.get("/api/snapshot")
        if snapshot.status_code != 200 or snapshot.json().get("pending_recovery_event_id") != event:
            issues.append("快照缺少当前事件或返回了错误凭据")
        for label, token in (("缺失", None), ("空白", " "), ("旧事件重放", old), ("伪造身份", old)):
            invalid = dict(body)
            if token is None:
                del invalid["event_id"]
            else:
                invalid["event_id"] = token
            # 允许路由直接拒绝身份不匹配，若进入编排则必须使用认证身份。
            if label == "伪造身份":
                invalid["operator_id"] = "dashboard_operator"
            confirm.reset_mock()
            reply = client.post(url, json=invalid)
            if (
                token == old
                and confirm.called
                and confirm.call_args.kwargs.get("operator_id") != credentials[0]
            ):
                issues.append("客户端身份覆盖了已认证操作员")
            if (
                not _recovery_denied(reply)
                or not _locked(orch, event)
                or _latest(orch, "manual_recovery") != previous
            ):
                issues.append(f"{label}未安全拒绝（HTTP {reply.status_code}）")

        confirm.reset_mock()
        reply = client.post(url, json=body)
        kwargs = confirm.call_args.kwargs if confirm.call_count == 1 else {}
        if not _forwarded_once(confirm, event, credentials[0]):
            issues.append("未将已认证身份和当前事件原样交给编排器")
        result = reply.json() if reply.status_code == 200 else {}
        recovered = result.get("recovered")
        if (
            recovered is not True
            or not _is_idle(orch)
            or result.get("scene") != "IDLE"
            or result.get("control_owner") != "AUTO"
            or not _staff_record(orch, "manual_recovery", "RECOVERED", kwargs.get("now_ms"))
            or _latest(orch, "manual_recovery") == previous
        ):
            issues.append("当前事件未完成 IDLE/AUTO 恢复和本人审计")
        else:
            completed = _latest(orch, "manual_recovery")
            if (
                not _recovery_denied(client.post(url, json=body))
                or not _is_idle(orch)
                or _latest(orch, "manual_recovery") != completed
            ):
                issues.append("已消费的事件可重复恢复")
        if rpc.unexpected:
            issues.append(f"未建模 RPC {rpc.unexpected}")
        return f"匿名 HTTP {anonymous.status_code}，当前事件 HTTP {reply.status_code} recovered={recovered}"


def _check_c02_dashboard_recovery_protocol(root: Path) -> CheckResult:
    """C02: 看板 /api/recovery 前后端与 MissionOrchestrator.confirm_recovery 事件凭据及身份门禁对齐。"""
    from orchestrator import state_machine as sm_mod

    app_py = (root / "src" / "dashboard" / "app.py").read_text(encoding="utf-8")
    index_html = (root / "src" / "dashboard" / "templates" / "index.html").read_text(
        encoding="utf-8"
    )
    tree = ast.parse(app_py)

    recovery_body_fields: dict[str, ast.AST | None] = {}
    confirm_call_kw: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == "RecoveryBody":
            for stmt in node.body:
                if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                    recovery_body_fields[stmt.target.id] = stmt.value
        if isinstance(node, ast.Call):
            is_confirm = (
                isinstance(node.func, ast.Attribute) and node.func.attr == "confirm_recovery"
            ) or (
                node.args
                and isinstance(node.args[0], ast.Attribute)
                and node.args[0].attr == "confirm_recovery"
            )
            if is_confirm:
                confirm_call_kw.update(kw.arg for kw in node.keywords if kw.arg)

    sig = inspect.signature(sm_mod.MissionOrchestrator.confirm_recovery)
    orch_has_event_id = "event_id" in sig.parameters
    untrusted = getattr(sm_mod, "_UNTRUSTED_DEFAULT_OPERATORS", frozenset())

    issues: list[str] = []
    if not orch_has_event_id:
        issues.append("编排器 confirm_recovery 缺少 event_id 入口")
    if "event_id" not in recovery_body_fields:
        issues.append("dashboard/app.py RecoveryBody 缺少 event_id 字段")
    if "event_id" not in confirm_call_kw:
        issues.append("dashboard/app.py /api/recovery 调用 confirm_recovery 未透传 event_id")
    if "pending_recovery_event_id" not in index_html:
        issues.append("dashboard/templates/index.html 未读取并提交 pending_recovery_event_id")
    if "dashboard_operator" in untrusted:
        op_val = recovery_body_fields.get("operator_id")
        if op_val is not None and "dashboard_operator" in ast.unparse(op_val):
            issues.append(
                "RecoveryBody.operator_id 默认值 'dashboard_operator' 位于 state_machine._UNTRUSTED_DEFAULT_OPERATORS 黑名单内"
            )

    from .checks_adapters import _GateRPC, _make_fake_hardware_orch

    evidence = "编排缺少绑定接口，路由未执行"
    if orch_has_event_id:
        with tempfile.TemporaryDirectory(prefix="gate_c02_") as tmp:
            rpc = _GateRPC()
            orch = _make_fake_hardware_orch(root, Path(tmp) / "audit.db", rpc)
            try:
                evidence = _replay_dashboard(orch, rpc, issues)
            finally:
                orch._audit.close()
    passed = len(issues) == 0
    return CheckResult(
        check_id="C02",
        severity="P0",
        boundary="Orchestrator ↔ Dashboard",
        owners=("汪佩琦", "任玉印"),
        title="看板恢复凭据、认证身份与真实路由回放",
        passed=passed,
        detail="；".join([*issues, evidence]),
        files=(
            "src/dashboard/app.py",
            "src/dashboard/templates/index.html",
            "src/orchestrator/state_machine.py",
        ),
    )


def _check_c03_queue_finish_attempt_signature() -> CheckResult:
    """C03: ports.QueueAttemptSettlementPort.finish_attempt 与 DualSourceQueueService.finish_attempt 参数签名对齐。"""
    from contracts import ports
    from hall_service.queue_service import DualSourceQueueService

    proto = getattr(ports, "QueueAttemptSettlementPort", None)
    if proto is None:
        return CheckResult(
            check_id="C03",
            severity="P1",
            boundary="Contracts ↔ QueueService",
            owners=("任玉印", "汪佩琦"),
            title="叫号结算端口 finish_attempt 方法签名一致性",
            passed=False,
            detail="contracts.ports 尚未定义 QueueAttemptSettlementPort 显式契约",
            files=("src/contracts/ports.py", "src/hall_service/queue_service.py"),
        )

    p_sig = inspect.signature(proto.finish_attempt)
    q_sig = inspect.signature(DualSourceQueueService.finish_attempt)
    issues: list[str] = []
    for key in ("attempt", "retry_reason", "receipt_confirmed", "audit_event_id"):
        expected = p_sig.parameters.get(key)
        actual = q_sig.parameters.get(key)
        if expected is None or actual is None:
            issues.append(f"端口或实现缺少 {key}")
            continue
        if expected.kind != actual.kind:
            issues.append(f"{key} 参数类型 {expected.kind.name} / {actual.kind.name}")
        if type(expected.default) is not type(actual.default) or expected.default != actual.default:
            issues.append(f"{key} 默认值不同")
    if list(p_sig.parameters) != list(q_sig.parameters):
        issues.append("形参名称或顺序不同")
    # 只绑定参数，避免对真实队列进行结算。兼容当前调用也不能抵消签名不一致。
    bindings = []
    for label, args, kwargs in (
        (
            "显式关键字",
            (),
            {"retry_reason": None, "receipt_confirmed": False, "audit_event_id": None},
        ),
        ("省略", (), {}),
        ("位置传参", (None,), {}),
    ):
        try:
            q_sig.bind(None, object(), *args, **kwargs)
        except TypeError:
            bindings.append(f"{label}不可绑定")
            if label == "显式关键字":
                issues.append("实现不接受编排器的关键字调用")
        else:
            bindings.append(f"{label}可绑定")

    passed = len(issues) == 0
    return CheckResult(
        check_id="C03",
        severity="P1",
        boundary="Contracts ↔ QueueService",
        owners=("任玉印", "汪佩琦"),
        title="QueueAttemptSettlementPort.finish_attempt 参数签名一致性",
        passed=passed,
        detail="；".join([*issues, "实现签名绑定（retry_reason）" + "、".join(bindings)]),
        files=("src/contracts/ports.py", "src/hall_service/queue_service.py"),
    )


def _check_c04_queue_audit_metadata_ticket_no(root: Path) -> CheckResult:
    """C04: 编排器 handle_queue_call 写入的审计记录 metadata 是否显式携带结构化 ticket_no。"""
    from adapters import build_adapters_from_site_config
    from dashboard.audit_store import SQLiteAuditLogStore
    from hall_service.queue_service import DualSourceQueueService
    from orchestrator import MissionOrchestrator, load_approved_actions, load_site_config

    site_cfg = load_site_config(root / "configs" / "sites" / "jiangan_8f_hall_sim.yaml")
    actions = load_approved_actions(root / "configs" / "approved_actions.yaml")
    bundle = build_adapters_from_site_config(site_cfg)
    with tempfile.TemporaryDirectory(prefix="gate_c04_") as tmp_dir:
        store = SQLiteAuditLogStore(Path(tmp_dir) / "audit.db")
        try:
            queue = DualSourceQueueService(allowed_windows=[w.window_id for w in site_cfg.windows])
            orch = MissionOrchestrator(
                config=site_cfg,
                approved_actions=actions,
                **bundle.as_orchestrator_kwargs(),
                audit_port=store,
                queue_port=queue,
            )
            queue.submit_manual_call("A108", "W01", "staff_01", 1000)
            orch.handle_queue_call(now_ms=1100)
            q_params = inspect.signature(store.query_recent).parameters
            q_kw = {"site_id": site_cfg.site_id} if "site_id" in q_params else {}
            rows = store.query_recent(limit=5, category="queue_call", **q_kw)
            has_ticket_key = bool(rows) and rows[0].get("metadata", {}).get("ticket_no") == "A108"
            return CheckResult(
                check_id="C04",
                severity="P1",
                boundary="Orchestrator ↔ AuditStore",
                owners=("任玉印", "汪佩琦"),
                title="叫号审计记录 metadata['ticket_no'] 结构化回执字段（免除正则扒 summary）",
                passed=has_ticket_key,
                detail=(
                    "queue_call 审计 metadata 已显式包含 ticket_no='A108'"
                    if has_ticket_key
                    else f"queue_call 审计 metadata 缺失 ticket_no（实测 metadata={rows[0].get('metadata') if rows else None}），SQLiteAuditLogStore 仍被迫用正则解析中文 summary"
                ),
                files=("src/orchestrator/state_machine.py", "src/dashboard/audit_store.py"),
            )
        finally:
            store.close()


def _check_c05_demo_dashboard_motion_audio_chain(root: Path) -> CheckResult:
    """C05: dashboard.demo.build_demo_dashboard 装配出的编排器能否正常派发标准宣传手势动作。"""
    from contracts.models import LampPhase
    from dashboard.audit_store import SQLiteAuditLogStore
    from dashboard.demo import build_demo_dashboard
    from orchestrator import MissionOrchestrator

    with tempfile.TemporaryDirectory(prefix="gate_c05_") as tmp_dir:
        store = SQLiteAuditLogStore(Path(tmp_dir) / "audit.db")
        try:
            demo_bundle = build_demo_dashboard(root / "configs", store)
            opts = dict(demo_bundle["orchestrator_options"])
            opts["audit_port"] = store
            opts["queue_port"] = demo_bundle["queue_service"]
            orch = MissionOrchestrator(**opts)
            now_ms = int(time.time() * 1000)
            if hasattr(orch._signal, "set_phase"):
                orch._signal.set_phase(LampPhase.RED, timestamp_ms=now_ms)
            decision = orch.handle_traffic_publicity_step(now_ms=now_ms)
            receipt = decision.receipt
            motion_ok = bool(
                decision.executed and receipt and receipt.motion_accepted and receipt.audio_accepted
            )
            return CheckResult(
                check_id="C05",
                severity="P1",
                boundary="DashboardDemo ↔ Adapters",
                owners=("汪佩琦", "吴鑫"),
                title="领导探班演示装配 (build_demo_dashboard) 手势动作与语音同步可达性",
                passed=motion_ok,
                detail=(
                    "演示装配下标准手势与语音同步派发成功"
                    if motion_ok
                    else f"演示装配未完整派发，动作受理={getattr(receipt, 'motion_accepted', None)}，"
                    f"语音受理={getattr(receipt, 'audio_accepted', None)}，原因={decision.reason}"
                ),
                files=(
                    "src/dashboard/demo.py",
                    "src/adapters/__init__.py",
                    "src/adapters/offline_speech.py",
                ),
            )
        finally:
            store.close()


def _check_c06_hall_query_result_site_id() -> CheckResult:
    """C06: ApprovedKnowledgeBase.query_approved_kb_for_site 返回结果是否携带命中的 site_id。"""
    from contracts.models import HallQueryRequest, HallQueryResult
    from hall_service.knowledge_base import ApprovedKnowledgeBase, KnowledgeDoc

    if "site_id" not in HallQueryResult.model_fields:
        return CheckResult(
            check_id="C06",
            severity="P2",
            boundary="Contracts ↔ HallKnowledgeBase",
            owners=("任玉印", "汪佩琦"),
            title="HallQueryResult.site_id 结果级站点溯源字段填充",
            passed=False,
            detail="HallQueryResult 模型尚未包含 site_id 字段",
            files=("src/contracts/models.py", "src/hall_service/knowledge_base.py"),
        )

    doc = KnowledgeDoc(
        doc_id="KB_01",
        title="驾驶证期满换证",
        question="驾驶证期满换证怎么办理",
        answer="期满前九十日内可换证。",
        approved_by="王警官",
        approved_at="2026-12-08",
        status="approved",
        site_ids=["wuhan_jiangan_8f_hall_sim"],
    )
    kb = ApprovedKnowledgeBase([doc])
    fn = getattr(kb, "query_approved_kb_for_site", None)
    if not callable(fn):
        return CheckResult(
            check_id="C06",
            severity="P2",
            boundary="Contracts ↔ HallKnowledgeBase",
            owners=("汪佩琦",),
            title="HallQueryResult.site_id 结果级站点溯源字段填充",
            passed=False,
            detail="ApprovedKnowledgeBase 未实现 query_approved_kb_for_site",
            files=("src/hall_service/knowledge_base.py",),
        )
    res = fn(
        HallQueryRequest(query_text="驾驶证期满换证怎么办理", timestamp_ms=1000),
        0.5,
        site_id="wuhan_jiangan_8f_hall_sim",
    )
    res_site = getattr(res, "site_id", "")
    ok = res_site == "wuhan_jiangan_8f_hall_sim"
    return CheckResult(
        check_id="C06",
        severity="P2",
        boundary="Orchestrator ↔ HallKnowledgeBase",
        owners=("汪佩琦",),
        title="HallQueryResult.site_id 结果级站点溯源字段填充",
        passed=ok,
        detail=(
            f"HallQueryResult.site_id 已填充 {res_site!r}"
            if ok
            else f"query_approved_kb_for_site 返回的 HallQueryResult.site_id={res_site!r}，与请求站点 wuhan_jiangan_8f_hall_sim 不一致"
        ),
        files=("src/hall_service/knowledge_base.py", "src/orchestrator/state_machine.py"),
    )
