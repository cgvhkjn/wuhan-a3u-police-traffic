"""04-02 本地复核看板 + WH-B1/WH-B2 后端服务（FastAPI）。

接口分层（重要）：看板只调用 `MissionOrchestrator` 的公开方法，绝不直接调用
`src/adapters/` 的硬件接口，否则会绕过状态机的合规仲裁与急停联锁。
`orchestrator` 允许为 None，此时看板退化为"日志与知识库只读模式"，
用于没有真机/未完成集成的联调阶段。
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import sqlite3
import time
from collections.abc import Callable, Mapping
from contextlib import asynccontextmanager, nullcontext
from functools import partial
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Annotated, Any
from uuid import uuid4

from anyio import CapacityLimiter, to_thread
from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.exception_handlers import http_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException

from contracts.models import (
    AuditLogEntry,
    ControlOwner,
    HallQueryRequest,
    QueueCallRecord,
    SceneMode,
    SiteConfig,
    TimingPlanOption,
)
from hall_service.knowledge_base import site_knowledge_scope
from hall_service.queue_service import (
    DualSourceQueueService,
    PendingQueueRetry,
    QueueAttempt,
    QueueValidationError,
)

from .access import OperatorAccess
from .audit_store import AuditConflictError, SQLiteAuditLogStore, _redact_text, redact_payload

_TEMPLATE_DIR = Path(__file__).parent / "templates"
_LOGGER = logging.getLogger(__name__)
_UNTRUSTED_RECOVERY_OPERATORS = frozenset(
    {
        "dashboard_operator",
        "default",
        "default_operator",
        "anonymous",
        "operator",
        "guest",
        "dashboard",
        "web",
        "unknown",
        "unknown_operator",
        "system",
        "auto",
    }
)


def _now_ms() -> int:
    return int(time.time() * 1000)


class HallQueryBody(BaseModel):
    query_text: str = Field(min_length=1, max_length=200)
    session_id: str = Field(default="dashboard", max_length=64)


class ManualCallBody(BaseModel):
    ticket_no: str = Field(min_length=1, max_length=16)
    window_id: str = Field(min_length=1, max_length=16)
    operator_id: str = Field(min_length=1, max_length=32)


class QueueRetryBody(BaseModel):
    confirmed: bool = Field(default=False, strict=True)
    round_id: str = Field(default="", max_length=64)


class QueueResolveBody(QueueRetryBody):
    operator_id: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,31}$")


class EstopBody(BaseModel):
    operator_id: str = Field(default="dashboard_operator", pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,31}$")
    reason: str = Field(default="看板人工触发急停", max_length=100)


class RecoveryBody(BaseModel):
    operator_id: str | None = Field(default=None, pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,31}$")
    note: str = Field(default="人工确认现场安全", max_length=200)
    event_id: str | None = Field(default=None, max_length=128)
    auth_token: str | None = Field(default=None, max_length=256)
    confirmed: bool | None = Field(default=None, strict=True)


class DemoResetBody(BaseModel):
    operator_id: str | None = Field(default=None, pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,31}$")
    event_id: str | None = Field(default=None, max_length=128)
    confirmed: bool | None = Field(default=None, strict=True)


class TimingBody(BaseModel):
    intersection_id: str = Field(min_length=1, max_length=64)
    period_label: str = Field(min_length=1, max_length=64)


class ReviewBody(BaseModel):
    operator_id: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,31}$")


def create_app(
    *,
    orchestrator: Any = None,
    orchestrator_options: Mapping[str, Any] | None = None,
    audit_store: Any = None,
    audit_site_id: str | None = None,
    knowledge_base: Any = None,
    queue_service: Any = None,
    live_interval_s: float = 2.0,
    sync_interval_s: float = 5.0,
    timing_plans: tuple[TimingPlanOption, ...] = (),
    frame_path: str | Path | None = None,
    frame_max_age_s: float = 10.0,
    operator_credentials: tuple[str, str] | None = None,
    mode_label: str = "",
    reset_simulated_estop: Callable[[], None] | None = None,
    owns_audit_store: bool = False,
) -> FastAPI:
    """构建看板，可从构造参数装配共用队列和审计实例的编排器。"""
    if audit_site_id is not None and (
        not isinstance(audit_site_id, str) or audit_site_id != audit_site_id.strip()
    ):
        raise ValueError("看板审计站点 ID 无效")

    recovery_grants: dict[str, tuple[str, str | None, str]] = {}
    recovery_grants_lock = Lock()
    recovery_bridge = False

    if orchestrator_options is not None:
        from orchestrator import MissionOrchestrator

        if orchestrator is not None:
            raise ValueError("请仅指定 orchestrator 或 orchestrator_options 其中一项")
        if not isinstance(audit_store, SQLiteAuditLogStore) or not isinstance(
            queue_service, DualSourceQueueService
        ):
            raise ValueError("集成看板需要 SQLiteAuditLogStore 和 DualSourceQueueService 实例")
        options = dict(orchestrator_options)
        configured_site = options["config"].site_id
        if not configured_site or configured_site != configured_site.strip():
            raise ValueError("编排器站点 ID 无效")
        if audit_site_id is not None and audit_site_id != configured_site:
            raise ValueError("看板审计站点与编排器站点不一致")
        for port_name, shared in (("audit_port", audit_store), ("queue_port", queue_service)):
            if port_name in options and options[port_name] is not shared:
                raise ValueError(f"{port_name} 必须与看板使用同一实例")
            options[port_name] = shared
        if (
            options["config"].mode == "hardware"
            and operator_credentials is not None
            and options.get("recovery_authenticator") is None
            and "recovery_authenticator" in inspect.signature(MissionOrchestrator).parameters
        ):
            # 由已认证的 HTTP 请求生成一次性服务端凭据，供编排器独立校验。
            def authenticate_recovery(
                *, operator_id: str, event_id: str | None, auth_token: str | None, note: str,
            ) -> bool:
                if auth_token is None:
                    return False
                with recovery_grants_lock:
                    grant = recovery_grants.pop(auth_token, None)
                return grant == (operator_id, event_id, note)

            options["recovery_authenticator"] = authenticate_recovery
            recovery_bridge = True
        orchestrator = MissionOrchestrator(**options)

    if orchestrator is not None:
        bound_site = orchestrator.config.site_id
        if not bound_site or bound_site != bound_site.strip():
            raise ValueError("编排器站点 ID 无效")
        if audit_site_id is not None and audit_site_id != bound_site:
            raise ValueError("看板审计站点与编排器站点不一致")
        audit_site_id = bound_site

    # 看板无可信站点时只能读取空范围。None 在审计存储层表示授权的全站查询。
    audit_site_id = audit_site_id or ""
    if (
        audit_site_id
        and isinstance(queue_service, DualSourceQueueService)
        and isinstance(audit_store, SQLiteAuditLogStore)
    ):
        # 同样约束无编排器的预览模式，拒绝绑定到另一个站点或另一审计实例的队列。
        queue_service.bind_recovery_store(audit_site_id, audit_store)
    else:
        # 不暴露未绑定本站持久化存储的队列，防止错站读写或无审计的内存票。
        queue_service = None

    # 急停使用独立容量，叫号、检索或普通请求占满工作线程后仍可受理。
    emergency_capacity = CapacityLimiter(1)
    emergency_lock = Lock()
    emergency_pending = 0

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        stop = asyncio.Event()

        async def retry_pending() -> None:
            while not stop.is_set():
                try:
                    await asyncio.to_thread(audit_store.sync_pending)
                except Exception as exc:
                    _LOGGER.warning("后台审计补传失败，将在下一轮重试（%s）", type(exc).__name__)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=sync_interval_s)
                except asyncio.TimeoutError:
                    pass

        task = None
        if getattr(audit_store, "sync_enabled", False) and sync_interval_s > 0:
            task = asyncio.create_task(retry_pending())
        try:
            yield
        finally:
            try:
                if task is not None:
                    stop.set()
                    await task
            finally:
                if owns_audit_store and audit_store is not None:
                    await asyncio.to_thread(audit_store.close)

    source_frame = Path(frame_path).resolve() if frame_path else None
    image_types = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png"}
    plans_by_id = {plan.plan_id: plan for plan in timing_plans}
    app = FastAPI(
        title="车管大厅复核看板",
        description="元苼具身智能挑战赛·武汉赛区赛题3：本地化复核看板与大厅业务后端",
        version="0.1.0",
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
    )
    app.add_middleware(OperatorAccess, credentials=operator_credentials)
    app.state.orchestrator = orchestrator
    app.state.audit_store = audit_store
    app.state.knowledge_base = knowledge_base
    app.state.queue_service = queue_service
    app.state.live_interval_s = max(0.5, float(live_interval_s))
    app.state.timing = None

    def _invoke(fn: Any, *args: Any, **kwargs: Any) -> Any:
        """把状态机的运行时拒绝（急停锁定、人工接管）翻译成 409 并统一脱敏（P2-R04）。"""
        try:
            return fn(*args, **kwargs)
        except QueueValidationError:
            raise
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=_redact_text(str(exc))) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=_redact_text(str(exc))) from exc

    @app.exception_handler(RequestValidationError)
    async def _invalid_request(_request: Request, exc: RequestValidationError) -> JSONResponse:
        # 错误输入可能包含证件号码或认证凭据，响应仅保留可定位字段的校验信息。
        return JSONResponse(
            status_code=422,
            content={"detail": [
                {"type": error["type"], "loc": redact_payload(list(error["loc"])), "msg": _redact_text(error["msg"])}
                for error in exc.errors()
            ]},
        )

    @app.exception_handler(StarletteHTTPException)
    async def _redacted_http_error(request: Request, exc: StarletteHTTPException):
        exc.detail = redact_payload(exc.detail)
        return await http_exception_handler(request, exc)

    def _audit_recovery_rejection(request: Request, status: int) -> None:
        store = app.state.audit_store
        orch = app.state.orchestrator
        if store is None or orch is None or not audit_site_id:
            return
        try:
            supplied = getattr(request.state, "recovery_event_id", None)
            current = getattr(orch, "pending_recovery_event_id", None)
            operator = getattr(request.state, "operator_id", None)
            entry = AuditLogEntry(
                event_id=f"evt_{uuid4().hex[:12]}", timestamp_ms=_now_ms(),
                site_id=audit_site_id, scene=orch.scene,
                category="dashboard_recovery_rejected", summary="看板恢复或演示复位请求被拒绝",
                result="REJECTED",
                human_annotation=f"已认证操作员 {operator}" if operator else "身份未验证",
                metadata={
                    "operation": request.url.path, "http_status": status,
                    "pending_recovery_event_id": current,
                    "submitted_event_sha256": sha256(supplied.encode()).hexdigest() if supplied else None,
                    "matched_current_event": bool(supplied and supplied == current),
                },
            )
            store.append_event(entry)
        except Exception as exc:
            _LOGGER.warning("看板恢复拒绝审计写入失败（%s）", type(exc).__name__)

    @app.middleware("http")
    async def _safe_http_boundary(request: Request, call_next):
        try:
            response = await call_next(request)
        except Exception as exc:
            # 不将异常对象或原始堆栈传播到 HTTP 与服务器日志。
            _LOGGER.error("看板请求处理出现未捕获异常（%s）", type(exc).__name__)
            response = JSONResponse(
                status_code=500, content={"detail": f"内部处理异常（{type(exc).__name__}）"},
            )
        if (
            request.method == "POST"
            and request.url.path in ("/api/recovery", "/api/demo/reset-estop")
            and (response.status_code >= 400 or getattr(request.state, "recovery_rejected", False))
        ):
            await to_thread.run_sync(_audit_recovery_rejection, request, response.status_code)
        return response

    def _require_orchestrator() -> Any:
        if app.state.orchestrator is None:
            raise HTTPException(
                status_code=503,
                detail="编排器未装配：当前为只读看板模式，请注入 MissionOrchestrator 后再操作",
            )
        return app.state.orchestrator

    def _operator(request: Request, fallback: str) -> str:
        return getattr(request.state, "operator_id", fallback)

    def _check_command_admission() -> None:
        # 这里只保护看板的准入状态。慢调用由编排器在锁外执行，并在返回后校验急停代次。
        with emergency_lock:
            if emergency_pending:
                raise HTTPException(status_code=409, detail="急停请求处理中")
        store = app.state.audit_store
        if store is not None and not store.health_check():
            raise HTTPException(status_code=503, detail="本地审计不可写，暂无法执行业务操作")

    # ---- 页面 -------------------------------------------------------------

    @app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        page = _TEMPLATE_DIR / "index.html"
        return HTMLResponse(page.read_text(encoding="utf-8"))

    @app.get("/api/monitor/frame")
    def monitor_frame() -> FileResponse:
        if not source_frame:
            raise HTTPException(status_code=404, detail="暂无经授权的本地画面")
        try:
            updated = source_frame.stat().st_mtime
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail="暂无经授权的本地画面") from exc
        if time.time() - updated > frame_max_age_s:
            raise HTTPException(status_code=503, detail="本地画面已过期")
        media_type = image_types.get(source_frame.suffix.lower())
        if media_type is None:
            raise HTTPException(status_code=404, detail="本地画面必须为 JPEG 或 PNG")
        return FileResponse(source_frame, media_type=media_type, headers={"Cache-Control": "no-store"})

    @app.post("/api/monitor/timing")
    def monitor_timing(body: TimingBody) -> dict[str, Any]:
        orch = _require_orchestrator()
        _check_command_admission()
        rec = _invoke(orch.handle_traffic_timing_step, body.intersection_id, body.period_label, _now_ms())
        if not rec.simulation_only:
            raise HTTPException(status_code=409, detail="只允许显示模拟配时方案")
        plan = plans_by_id.get(rec.recommended_plan_id)
        phases = [] if plan is None else [
            {"label": "主路通行", "seconds": plan.main_green_sec},
            {"label": "支路通行", "seconds": plan.branch_green_sec},
            {"label": "行人通行", "seconds": plan.pedestrian_green_sec},
        ]
        if plan is not None:
            remaining = plan.cycle_sec - sum(phase["seconds"] for phase in phases)
            if remaining < 0:
                phases = []
            elif remaining:
                phases.append({"label": "全红", "seconds": remaining})
        result = {"recommendation": redact_payload(rec.model_dump(mode="json")), "phases": phases}
        app.state.timing = result
        return result

    # ---- 健康与状态 -------------------------------------------------------

    def _knowledge_count() -> int:
        if not audit_site_id:
            return 0
        kb = app.state.knowledge_base
        try:
            with site_knowledge_scope(audit_site_id):
                count = getattr(kb, "doc_count", 0)
        except Exception:  # noqa: BLE001 - 知识库异常时按本站无可用条目处理。
            return 0
        return count if isinstance(count, int) and not isinstance(count, bool) else 0

    def _business_ready(
        audit_writable: bool, kb_docs: int, *, runtime_snapshot: Mapping[str, Any] | None = None,
        runtime_available: bool = True,
    ) -> tuple[bool, dict[str, str]]:
        """合并编排就绪结论和看板本地依赖，硬件模式缺少可信结论时保持未就绪。"""
        orch = app.state.orchestrator
        queue = app.state.queue_service
        issues: dict[str, str] = {}
        if orch is None:
            issues["dashboard_orchestrator"] = "编排器未装配"
        if not audit_site_id or (orch is not None and orch.config.site_id != audit_site_id):
            issues["dashboard_site"] = "看板缺少本站配置或站点与编排器不一致"
        if not audit_writable:
            issues["dashboard_audit"] = "本地审计不可写或未装配"
        if kb_docs <= 0:
            issues["dashboard_knowledge"] = "本站看板无可用审核知识条目"
        try:
            queue_ready = queue is not None and queue.health_check() is True
        except Exception:  # noqa: BLE001 - 队列依赖异常不得标为业务就绪。
            queue_ready = False
        if not queue_ready:
            issues["dashboard_queue"] = "叫号服务不可用或未装配"

        if orch is None:
            return False, issues
        if not runtime_available:
            issues["orchestrator_readiness"] = "编排器运行快照不可用"
            return False, issues

        try:
            readiness = getattr(orch, "get_business_readiness", None)
            if runtime_snapshot is not None and {"business_ready", "readiness_issues"} <= runtime_snapshot.keys():
                ready = runtime_snapshot["business_ready"]
                reported = runtime_snapshot["readiness_issues"]
            elif callable(readiness):
                ready, reported = readiness()
            elif orch.config.mode == "simulation":
                # 旧版编排器仍可用于离线演示；不能据此确认硬件准入。
                ready = (
                    orch.scene not in (SceneMode.ESTOP, SceneMode.FAULT, SceneMode.MANUAL_OVERRIDE, SceneMode.SELF_CHECK)
                    and orch.control_owner == ControlOwner.AUTO
                )
                reported = {}
            else:
                ready = False
                reported = {"orchestrator_readiness": "硬件模式缺少编排器可信业务就绪接口"}
            if type(ready) is not bool or not isinstance(reported, dict) or any(
                not isinstance(key, str) or not isinstance(value, str) for key, value in reported.items()
            ):
                raise ValueError("编排器就绪接口返回格式无效")
            issues.update(reported)
            if not ready and not reported:
                issues["orchestrator_readiness"] = "编排器当前未达到业务就绪条件"
        except Exception:  # noqa: BLE001 - 就绪接口异常或格式错误均不可视作硬件准入。
            issues["orchestrator_readiness"] = "编排器业务就绪状态不可用"
        return not issues, issues

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        store = app.state.audit_store
        audit_writable = store is not None and store.health_check()
        kb_docs = _knowledge_count()
        queue_pending = 0
        try:
            audit_stats = store.stats(site_id=audit_site_id) if store is not None else {}
            if app.state.queue_service is not None:
                queue_pending = app.state.queue_service.pending_manual_count()
        except sqlite3.Error:
            audit_writable = False
            audit_stats = {}
        business_ready, readiness_issues = _business_ready(audit_writable, kb_docs)
        return {
            "status": "degraded" if store is not None and not audit_writable else "ok",
            "service_alive": True,
            "business_ready": business_ready,
            "readiness_issues": readiness_issues,
            "orchestrator_bound": app.state.orchestrator is not None,
            "audit_store": audit_writable,
            "audit_stats": audit_stats,
            "kb_docs": kb_docs,
            "queue_pending": queue_pending,
        }

    @app.get("/api/site")
    def site_info() -> dict[str, Any]:
        orch = app.state.orchestrator
        if orch is None:
            return {"site_id": audit_site_id, "windows": []}
        cfg = orch.config
        return {
            "site_id": cfg.site_id,
            "site_name": cfg.site_name,
            "robot_model": cfg.robot_model,
            "mode": cfg.mode,
            "network_mode": cfg.network_mode,
            "windows": [
                {"window_id": w.window_id, "label": w.label, "direction_hint": w.direction_hint}
                for w in cfg.windows
            ],
        }

    @app.get("/api/snapshot")
    def snapshot() -> dict[str, Any]:
        store = app.state.audit_store
        orch = app.state.orchestrator
        runtime_snapshot: Mapping[str, Any] | None = None
        runtime_available = True
        base: dict[str, Any] = {
            "scene": "UNBOUND",
            "control_owner": "UNKNOWN",
            "site_id": audit_site_id,
            "pending_audit_logs": 0,
            "metrics": {},
        }
        if orch is not None:
            try:
                runtime_snapshot = orch.get_runtime_snapshot()
                base.update(runtime_snapshot)
                base["pending_audit_logs"] = 0
            except Exception:  # noqa: BLE001 - 无法读取运行快照时保持业务未就绪。
                runtime_available = False
                base["scene"] = "UNKNOWN"
        audit_writable = store is not None and store.health_check()
        if store:
            try:
                audit_stats = store.stats(site_id=audit_site_id)
                base["pending_audit_logs"] = audit_stats["pending"]
                base["audit_stats"] = audit_stats
                base["metrics"] = {
                    **base["metrics"],
                    "human_review_pending_count": audit_stats["human_review"],
                }
                base["review_items"] = store.query_recent(limit=8, only_review=True, site_id=audit_site_id)
            except sqlite3.Error:
                audit_writable = False
        base["timing"] = app.state.timing
        base["mode_label"] = mode_label
        base["mode"] = orch.config.mode if orch is not None else ""
        base["orchestrator_bound"] = orch is not None
        base["service_alive"] = True
        business_ready, readiness_issues = _business_ready(
            audit_writable, _knowledge_count(),
            runtime_snapshot=runtime_snapshot, runtime_available=runtime_available,
        )
        base["business_ready"] = business_ready
        base["readiness_issues"] = readiness_issues
        base["synthetic_frame"] = reset_simulated_estop is not None
        base["frame_configured"] = bool(
            source_frame and source_frame.suffix.lower() in image_types
        )
        return base

    # ---- WH-B1 大厅问答 ---------------------------------------------------

    @app.post("/api/hall/query")
    def hall_query(body: HallQueryBody) -> dict[str, Any]:
        orch = _require_orchestrator()
        _check_command_admission()
        req = HallQueryRequest(
            query_text=body.query_text, session_id=body.session_id, timestamp_ms=_now_ms()
        )
        store = app.state.audit_store
        capture = store.capture_hall_receipts() if isinstance(store, SQLiteAuditLogStore) else nullcontext([])
        with site_knowledge_scope(orch.config.site_id), capture as receipts:
            result = _invoke(orch.handle_hall_query, req)
        receipt = receipts[0] if len(receipts) == 1 else None
        if receipt is not None and (receipt.site_id != orch.config.site_id or receipt.timestamp_ms != req.timestamp_ms):
            receipt = None
        audio_mode = receipt.metadata.get("audio_mode") if receipt is not None else None
        muted = orch.config.hall_audio_muted
        if audio_mode is None and muted:
            audio_mode = "muted_display_only"
        source_site = getattr(result, "site_id", "")
        source_verified = receipt.metadata.get("source_verified") if receipt is not None else None
        block_reason = (
            receipt.metadata.get("block_reason") if receipt is not None else getattr(result, "block_reason", "")
        )
        source_blocked = source_verified is False or bool(source_site and source_site != orch.config.site_id)
        verify_doc = getattr(app.state.knowledge_base, "has_approved_doc_for_site", None)
        if callable(verify_doc):
            source_ids = set(result.matched_doc_ids)
            if result.selected_doc_id:
                source_ids.add(result.selected_doc_id)
            try:
                source_blocked = source_blocked or any(
                    verify_doc(orch.config.site_id, doc_id) is not True for doc_id in source_ids
                )
            except Exception:
                source_blocked = True
        if source_blocked:
            source_verified = False
            block_reason = "source_unverified_blocked"
        audio_accepted = None
        if receipt is not None and not muted:
            reported = receipt.metadata.get("audio_accepted")
            if isinstance(reported, bool):
                audio_accepted = reported
            elif "audio_accepted" not in receipt.metadata and receipt.result == "ANSWERED":
                audio_accepted = True
            elif "audio_accepted" not in receipt.metadata and receipt.result in ("AUDIO_FAIL", "AUDIO_TOO_LONG"):
                audio_accepted = False
        return {
            "answer_text": "该事项需要工作人员核实后办理，请稍候。" if source_blocked else result.answer_text,
            "confidence": 0.0 if source_blocked else result.confidence,
            "matched_doc_ids": [] if source_blocked else result.matched_doc_ids,
            "selected_doc_id": "" if source_blocked else result.selected_doc_id,
            "checklist_items": [] if source_blocked else result.checklist_items,
            "site_id": "" if source_blocked else source_site,
            "source_verified": source_verified if type(source_verified) is bool else None,
            "needs_human_review": source_blocked or result.needs_human_review,
            "fallback_reason": "审核知识库来源无法核验" if source_blocked else result.fallback_reason,
            "audio_mode": audio_mode,
            "block_reason": block_reason or "",
            "display_mode": "muted_display_only" if muted else None,
            "audio_accepted": audio_accepted,
            "human_review_required": source_blocked or result.needs_human_review or bool(receipt and receipt.human_review_required),
            "audit_result": receipt.result if receipt is not None else None,
            "audit_event_id": receipt.event_id if receipt is not None else None,
        }

    # ---- WH-B2 双源叫号 ---------------------------------------------------

    @app.post("/api/queue/manual")
    def queue_manual(body: ManualCallBody, request: Request) -> dict[str, Any]:
        queue = app.state.queue_service
        if queue is None:
            raise HTTPException(status_code=503, detail="叫号服务缺少可信站点或本地持久化存储")
        try:
            record = queue.submit_manual_call(
                ticket_no=body.ticket_no,
                window_id=body.window_id,
                operator_id=_operator(request, body.operator_id),
                timestamp_ms=_now_ms(),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=_redact_text(str(exc))) from exc
        except sqlite3.Error as exc:
            raise HTTPException(status_code=503, detail="人工票写入失败，请稍后重试") from exc
        return _record_payload(record, pending=queue.pending_manual_count())

    @app.post("/api/queue/next")
    def queue_next() -> JSONResponse:
        return _dispatch_queue_call()

    @app.post("/api/queue/retry/{ticket_no}")
    def queue_retry(ticket_no: str, body: QueueRetryBody) -> JSONResponse:
        if not body.confirmed:
            raise HTTPException(status_code=409, detail="请先核对上一轮没有完成播报")
        return _dispatch_queue_call(retry_ticket=ticket_no, retry_round_id=body.round_id)

    @app.post("/api/queue/resolve/{ticket_no}")
    def queue_resolve(ticket_no: str, body: QueueResolveBody, request: Request) -> dict[str, Any]:
        if not body.confirmed:
            raise HTTPException(status_code=409, detail="请先在现场确认该票已经播报")
        orch = _require_orchestrator()
        queue = app.state.queue_service
        store = app.state.audit_store
        if not isinstance(queue, DualSourceQueueService) or not isinstance(store, SQLiteAuditLogStore):
            raise HTTPException(status_code=503, detail="叫号队列或本地审计未装配")

        operator_id = _operator(request, body.operator_id)
        event_id = f"evt_{uuid4().hex[:12]}"
        when, site_id, scene = _now_ms(), orch.config.site_id, orch.scene

        def make_resolution(pending: PendingQueueRetry) -> AuditLogEntry:
            record = pending.record
            return AuditLogEntry(
                event_id=event_id, timestamp_ms=when, site_id=site_id, scene=scene,
                category="queue_resolution", summary=f"人工确认票号 {record.ticket_no} 已播报并结案",
                result="RESOLVED", human_annotation=f"操作员 {operator_id} 现场确认已播报",
                metadata={
                    "ticket_no": record.ticket_no, "window_id": record.window_id,
                    "source": record.source.value, "prior_status": pending.status,
                },
            )
        try:
            record = queue.resolve_retry_round(ticket_no, body.round_id, make_resolution)
        except QueueValidationError as exc:
            raise HTTPException(status_code=409, detail=_redact_text(str(exc))) from exc
        except sqlite3.Error as exc:
            _LOGGER.warning("人工叫号结案审计写入失败（%s）", type(exc).__name__)
            raise HTTPException(status_code=503, detail="结案审计写入失败，票据仍待核对") from exc
        if record is None:
            raise HTTPException(status_code=404, detail="该票当前不在待核对列表，请刷新")
        return {"status": "RESOLVED", "audit_event_id": event_id, **_record_payload(record)}

    def _dispatch_queue_call(
        retry_ticket: str | None = None, retry_round_id: str | None = None,
    ) -> JSONResponse:
        try:
            return _dispatch_tracked_queue_call(retry_ticket, retry_round_id)
        except QueueValidationError as exc:
            raise HTTPException(status_code=409, detail=_redact_text(str(exc))) from exc
        except sqlite3.Error as exc:
            _LOGGER.warning("叫号核对轮次写入失败（%s）", type(exc).__name__)
            raise HTTPException(status_code=503, detail="叫号存储暂不可用，请刷新并核对票据") from exc

    def _dispatch_tracked_queue_call(
        retry_ticket: str | None, retry_round_id: str | None,
    ) -> JSONResponse:
        orch = _require_orchestrator()
        _check_command_admission()
        queue = app.state.queue_service
        store = app.state.audit_store
        if not isinstance(queue, DualSourceQueueService) or not isinstance(store, SQLiteAuditLogStore):
            raise HTTPException(status_code=503, detail="叫号队列或本地审计未装配")
        when = _now_ms()
        interruption = None
        with queue.track_attempt(retry_ticket, require_receipt=True, retry_round_id=retry_round_id) as attempt:
            try:
                record = _invoke(orch.handle_queue_call, when)
            except HTTPException as exc:
                record = attempt.record
                if exc.status_code != 409 or record is None:
                    raise
                interruption = str(exc.detail)
                reason = "INTERRUPTED" if attempt.proposed_retry_reason == "INTERRUPTED" else "UNCONFIRMED"
                if attempt.receipt is None and not attempt.receipt_invalid:
                    _log_interrupted_call(orch, store, record, when, result=reason, round_id=attempt.round_id)
                if not attempt.finish_reported:
                    queue.finish_attempt(attempt, retry_reason=reason)
                elif attempt.proposed_retry_reason != reason:
                    attempt.settlement_conflict = True
            except sqlite3.Error as exc:
                _LOGGER.warning("叫号审计写入失败（%s）", type(exc).__name__)
                record = attempt.record
                if record is None:
                    raise HTTPException(status_code=503, detail="本地审计暂不可用") from exc
                attempt.settlement_conflict = True
            if record != attempt.record:
                attempt.settlement_conflict = True
            elif record is not None and not attempt.finish_reported and not attempt.settlement_conflict:
                # V2.1 由 HTTP 外层交接唯一回执的结果。队列在认领退出时再次核验 SQLite。
                receipt = attempt.receipt
                result = receipt.result if receipt is not None and not attempt.receipt_invalid else "UNCONFIRMED"
                reason = None if result == "CALLED" else result if result in ("AUDIO_FAIL", "INTERRUPTED") else "UNCONFIRMED"
                queue.finish_attempt(
                    attempt, retry_reason=reason, receipt_confirmed=receipt is not None and not attempt.receipt_invalid,
                    audit_event_id=receipt.event_id if receipt is not None and not attempt.receipt_invalid else None,
                )

        if attempt.record is not None:
            return _complete_queue_call(attempt, attempt.record, interruption=interruption)

        if retry_ticket is not None:
            raise HTTPException(status_code=404, detail="该票当前不在待重试列表，请刷新")
        return JSONResponse(_queue_outcome("EMPTY", detail="当前没有待叫号票号"))

    @app.get("/api/queue/status")
    def queue_status() -> dict[str, Any]:
        queue = app.state.queue_service
        if queue is None:
            raise HTTPException(status_code=503, detail="叫号服务缺少可信站点或本地持久化存储")
        return {
            "api_enabled": queue.api_enabled,
            "pending_manual": queue.pending_manual_count(),
            "last_source": queue.last_source.value if queue.last_source else None,
            "last_error": queue.last_error,
            "pending_retries": [
                {
                    **_record_payload(pending.record), "status": pending.status,
                    "round_id": pending.round_id, "audit_event_id": pending.audit_event_id,
                }
                for pending in queue.pending_retry_details()
            ],
        }

    # ---- 04-02 日志与复核 -------------------------------------------------

    @app.get("/api/audit/recent")
    def audit_recent(
        limit: Annotated[int, Query(ge=1, le=500)] = 30, only_pending: bool = False
    ) -> dict[str, Any]:
        store = app.state.audit_store
        if store is None:
            raise HTTPException(status_code=503, detail="日志库未装配")
        return {
            "stats": store.stats(site_id=audit_site_id),
            "items": store.query_recent(
                limit=limit, only_pending=only_pending, include_review_status=True, site_id=audit_site_id,
            ),
        }

    @app.post("/api/audit/sync")
    def audit_sync() -> dict[str, Any]:
        store = app.state.audit_store
        if store is None:
            raise HTTPException(status_code=503, detail="日志库未装配")
        synced = store.sync_pending(site_id=audit_site_id)
        return {
            "synced": synced, "pending": store.pending_count(site_id=audit_site_id),
            "configured": store.sync_enabled,
        }

    @app.post("/api/audit/review/{event_id}/ack")
    def review_ack(event_id: str, body: ReviewBody, request: Request) -> dict[str, str]:
        store = app.state.audit_store
        if store is None:
            raise HTTPException(status_code=503, detail="日志库未装配")
        try:
            status = store.acknowledge_review(
                event_id, _operator(request, body.operator_id), _now_ms(), site_id=audit_site_id,
            )
        except AuditConflictError as exc:
            raise HTTPException(status_code=409, detail=_redact_text(str(exc))) from exc
        except sqlite3.Error as exc:
            _LOGGER.warning("复核确认审计写入失败（%s）", type(exc).__name__)
            raise HTTPException(status_code=503, detail="复核确认写入失败，请稍后重试") from exc
        if status == "not_found":
            raise HTTPException(status_code=404, detail="没有找到需要人工复核的记录")
        return {"status": status}

    # ---- 安全：急停与恢复（仅经编排器） -----------------------------------

    @app.post("/api/estop")
    async def estop(body: EstopBody, request: Request) -> dict[str, Any]:
        nonlocal emergency_pending
        orch = _require_orchestrator()
        operator_id = _operator(request, body.operator_id)
        with emergency_lock:
            emergency_pending += 1
        try:
            return await to_thread.run_sync(
                partial(_trigger_estop, orch, body.reason, operator_id), limiter=emergency_capacity
            )
        finally:
            with emergency_lock:
                emergency_pending -= 1

    def _trigger_estop(orch: Any, reason: str, operator_id: str) -> dict[str, Any]:
        when = _now_ms()
        accepted = None
        try:
            _invoke(orch.trigger_estop, reason=reason, now_ms=when, operator_id=operator_id)
            store = app.state.audit_store
            events = store.query_recent(
                limit=1, category="estop", site_id=orch.config.site_id,
            ) if store is not None else []
            if events and events[0]["timestamp_ms"] == when:
                accepted = events[0]["metadata"].get("software_estop_ok")
        except sqlite3.Error as exc:
            _LOGGER.warning("无法通过本地审计确认软件急停回执（%s）", type(exc).__name__)
        return {
            "scene": orch.scene.value, "control_owner": orch.control_owner.value,
            "software_estop_accepted": accepted,
        }

    def _resolve_recovery_operator(request: Request, body_operator: str | None) -> str:
        """C02：已认证请求绝不允许客户端身份覆写；未认证本机模式禁止匿名与默认占位身份。"""
        authed = getattr(request.state, "operator_id", None)
        cleaned_body = (body_operator or "").strip()
        if authed:
            if authed.lower() in _UNTRUSTED_RECOVERY_OPERATORS or (
                cleaned_body and cleaned_body != authed
            ):
                raise HTTPException(
                    status_code=403,
                    detail="请求体操作员身份与已认证工作人员账号不一致，已拒绝",
                )
            return authed
        if not cleaned_body or cleaned_body.lower() in _UNTRUSTED_RECOVERY_OPERATORS:
            raise HTTPException(
                status_code=403,
                detail="恢复操作必须提供具名授权操作员身份，拒绝匿名或默认占位身份",
            )
        return cleaned_body

    @app.post("/api/demo/reset-estop")
    def demo_reset_estop(body: DemoResetBody, request: Request) -> dict[str, Any]:
        """独立演示复位接口：仅用于离线模拟演示，彻底与 /api/recovery 鉴权恢复路径拆离（C02）。"""
        if reset_simulated_estop is None:
            raise HTTPException(status_code=404, detail="当前未启用离线模拟急停复位能力")
        orch = _require_orchestrator()
        if orch.config.mode != "simulation":
            raise HTTPException(status_code=404, detail="当前未启用离线模拟急停复位能力")
        _check_command_admission()
        request.state.recovery_event_id = body.event_id
        operator_id = _resolve_recovery_operator(request, body.operator_id)
        with emergency_lock:
            pending = getattr(orch, "pending_recovery_event_id", None)
            if (
                emergency_pending
                or orch.scene != SceneMode.ESTOP
                or body.confirmed is False
                or body.event_id != pending
            ):
                raise HTTPException(status_code=409, detail="当前模拟急停事件已变化，请重新核对")
            reset_simulated_estop()
        return {
            "reset": True,
            "operator_id": operator_id,
            "scene": orch.scene.value,
            "control_owner": orch.control_owner.value,
        }

    @app.post("/api/recovery")
    def recovery(body: RecoveryBody, request: Request) -> JSONResponse:
        orch = _require_orchestrator()
        _check_command_admission()
        request.state.recovery_event_id = body.event_id
        operator_id = _resolve_recovery_operator(request, body.operator_id)
        pending_event = getattr(orch, "pending_recovery_event_id", None)
        if body.confirmed is False or body.event_id != pending_event:
            return JSONResponse(
                {
                    "recovered": False,
                    "scene": orch.scene.value,
                    "control_owner": orch.control_owner.value,
                    "pending_recovery_event_id": pending_event,
                    "detail": "恢复事件凭据缺失或已变化，请重新核对",
                },
                status_code=409,
            )

        raw_confirm = getattr(orch.confirm_recovery, "_mock_wraps", None) or orch.confirm_recovery
        try:
            raw_confirm = inspect.unwrap(raw_confirm)
        except ValueError:
            pass
        confirm_params = inspect.signature(raw_confirm).parameters
        has_var_kw = any(p.kind is inspect.Parameter.VAR_KEYWORD for p in confirm_params.values())
        supports_event_id = "event_id" in confirm_params or has_var_kw
        supports_auth_token = "auth_token" in confirm_params or has_var_kw

        auth_token = body.auth_token
        grant_token = None
        if recovery_bridge:
            if getattr(request.state, "operator_id", None) != operator_id:
                raise HTTPException(status_code=403, detail="恢复必须由已认证的工作人员执行")
            grant_token = auth_token = uuid4().hex
            with recovery_grants_lock:
                recovery_grants[grant_token] = (operator_id, body.event_id, body.note)
        try:
            if supports_event_id and supports_auth_token and auth_token is not None:
                ok = _invoke(
                    orch.confirm_recovery,
                    operator_id=operator_id,
                    note=body.note,
                    now_ms=_now_ms(),
                    event_id=body.event_id,
                    auth_token=auth_token,
                )
            elif supports_event_id:
                ok = _invoke(
                    orch.confirm_recovery,
                    operator_id=operator_id,
                    note=body.note,
                    now_ms=_now_ms(),
                    event_id=body.event_id,
                )
            else:
                ok = _invoke(
                    orch.confirm_recovery,
                    operator_id=operator_id,
                    note=body.note,
                    now_ms=_now_ms(),
                )
        finally:
            if grant_token is not None:
                with recovery_grants_lock:
                    recovery_grants.pop(grant_token, None)
        request.state.recovery_rejected = not ok
        return JSONResponse(
            {
                "recovered": bool(ok),
                "scene": orch.scene.value,
                "control_owner": orch.control_owner.value,
                "pending_recovery_event_id": getattr(orch, "pending_recovery_event_id", None),
            }
        )

    # ---- 大屏实时推送 -----------------------------------------------------

    @app.websocket("/ws/live")
    async def live(ws: WebSocket) -> None:
        def live_payload() -> dict[str, Any]:
            payload = snapshot()
            queue = app.state.queue_service
            store = app.state.audit_store
            try:
                status = queue_status() if queue is not None else None
            except sqlite3.Error:
                status = None
            payload["queue_pending"] = status["pending_manual"] if status is not None else 0
            if status is not None:
                payload["queue_status"] = status
            if store:
                try:
                    payload["recent"] = store.query_recent(
                        limit=8, include_review_status=True, site_id=audit_site_id,
                    )
                except sqlite3.Error:
                    payload["recent"] = []
            return payload

        await ws.accept()
        interval = app.state.live_interval_s
        try:
            while True:
                payload = await asyncio.to_thread(live_payload)
                await ws.send_json(payload)
                try:
                    message = await asyncio.wait_for(ws.receive(), timeout=interval)
                    if message["type"] == "websocket.disconnect":
                        return
                except asyncio.TimeoutError:
                    pass
        except (WebSocketDisconnect, RuntimeError):
            return

    return app


def _complete_queue_call(
    attempt: QueueAttempt, record: QueueCallRecord, *, interruption: str | None = None,
) -> JSONResponse:
    reason = attempt.settled_retry_reason
    receipt = attempt.receipt
    event_id = attempt.settled_audit_event_id
    if reason is None and event_id is not None and receipt is not None:
        return JSONResponse(_queue_outcome(
            "CALLED", record, audit_event_id=event_id, audio_mode=receipt.metadata.get("audio_mode"),
        ))
    if reason == "AUDIO_FAIL":
        return JSONResponse(_queue_outcome(
            "AUDIO_FAIL", record, detail="播报未受理，票号已保留，请核对后重试",
            retryable=True, audit_event_id=event_id,
        ))
    if reason == "INTERRUPTED":
        return JSONResponse(_queue_outcome(
            "INTERRUPTED", record, detail=f"{interruption or '叫号中断'}；票号已保留，请核对后重试",
            retryable=True, audit_event_id=event_id,
        ), status_code=409)
    return _unconfirmed_queue_call(record, retryable=True, audit_event_id=event_id)


def _unconfirmed_queue_call(
    record: QueueCallRecord, *, retryable: bool, audit_event_id: str | None = None,
) -> JSONResponse:
    detail = "播报状态未确认，票号已保留，请先在现场核对" if retryable else "播报状态未确认，请先在现场核对"
    return JSONResponse(_queue_outcome(
        "UNCONFIRMED", record, detail=detail, retryable=retryable, audit_event_id=audit_event_id,
    ))


def _log_interrupted_call(
    orch: Any, store: SQLiteAuditLogStore, record: QueueCallRecord, when: int,
    *, result: str = "INTERRUPTED", round_id: str,
) -> str | None:
    event_id = f"evt_{uuid4().hex[:12]}"
    entry = AuditLogEntry(
        event_id=event_id, timestamp_ms=when, site_id=orch.config.site_id, scene=orch.scene,
        category="queue_call", summary=f"叫号中断，已保留票号 {record.ticket_no}",
        result=result, human_review_required=True,
        metadata={
            "ticket_no": record.ticket_no, "window_id": record.window_id,
            "source": record.source.value,
            "round_id": round_id,
        },
    )
    try:
        return event_id if store.append_event(entry) else None
    except sqlite3.Error as exc:
        _LOGGER.warning("叫号中断已保留，写入中断审计失败（%s）", type(exc).__name__)
        return None


def _queue_outcome(
    status: str, record: QueueCallRecord | None = None, *, detail: str = "",
    retryable: bool = False, audit_event_id: str | None = None, audio_mode: str | None = None,
) -> dict[str, Any]:
    audio = {"CALLED": True, "AUDIO_FAIL": False}.get(status)
    return {
        "status": status, "taken": record is not None, "called": status == "CALLED",
        "audio_accepted": None if audio_mode == "muted_display_only" else audio,
        "audio_mode": audio_mode, "retryable": retryable,
        "audit_event_id": audit_event_id, "detail": detail,
        **(_record_payload(record) if record is not None else {}),
    }


def _record_payload(record: QueueCallRecord, *, pending: int | None = None) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "ticket_no": record.ticket_no,
        "window_id": record.window_id,
        "source": record.source.value,
        "timestamp_ms": record.timestamp_ms,
        "operator_id": record.operator_id,
    }
    if pending is not None:
        payload["pending_manual"] = pending
    return payload


def build_default_app() -> FastAPI:
    """按环境变量装配默认应用，供 `uvicorn dashboard.app:build_default_app --factory` 启动。

    环境变量：
    - `AUDIT_DB`：SQLite 路径，默认 `runtime/audit.db`（已被 .gitignore 忽略）
    - `QUEUE_API_URL`：授权叫号接口地址，缺省时只走人工录入通道
    """
    from hall_service import (
        DualSourceQueueService,
        load_default_knowledge_base,
    )

    from .audit_store import SQLiteAuditLogStore

    demo = os.environ.get("HALL_DASHBOARD_DEMO") == "1"
    user, password = os.environ.get("DASHBOARD_OPERATOR_ID"), os.environ.get("DASHBOARD_PASSWORD")
    if (user is None) != (password is None):
        raise ValueError("必须同时配置 DASHBOARD_OPERATOR_ID 与 DASHBOARD_PASSWORD")
    credentials = (user, password) if user is not None and password is not None else None
    db_path = os.environ.get("AUDIT_DB", "runtime/demo-audit.db" if demo else "runtime/audit.db")
    store = SQLiteAuditLogStore(db_path)
    model_dir = os.environ.get("HALL_BGE_MODEL_DIR")
    try:
        if demo:
            from .demo import build_demo_dashboard

            config_dir = Path(os.environ.get("DASHBOARD_DEMO_CONFIG_DIR", "configs"))
            return create_app(
                **build_demo_dashboard(config_dir, store, model_dir),
                operator_credentials=credentials, owns_audit_store=True,
            )
        site = _load_dashboard_site(os.environ.get("SITE_CONFIG", "configs/scene_template.yaml"))
        kb = load_default_knowledge_base(
            os.environ.get("HALL_KB_DIR"),
            allow_demo=os.environ.get("HALL_DEMO_KB") == "1",
            model_dir=model_dir,
            site_id=site.site_id if site is not None else None,
        )
        queue = (
            DualSourceQueueService(
                api_url=os.environ.get("QUEUE_API_URL"),
                allowed_windows=[window.window_id for window in site.windows] if site.windows else None,
            )
            if site is not None else None
        )
        return create_app(
            audit_store=store, knowledge_base=kb, queue_service=queue,
            audit_site_id=site.site_id if site is not None else "",
            frame_path=os.environ.get("DASHBOARD_FRAME_PATH"),
            operator_credentials=credentials, mode_label="只读预览 · 编排器未装配",
            owns_audit_store=True,
        )
    except Exception:
        store.close()
        raise


def _load_dashboard_site(config_path: str) -> SiteConfig | None:
    """只读看板可在站点配置缺失时启动。"""
    try:
        from orchestrator import load_site_config

        site = load_site_config(config_path)
        return site if site.site_id and site.site_id == site.site_id.strip() else None
    except Exception:  # noqa: BLE001 - 缺配置时保持空站点访问范围，不影响看板启动
        return None
