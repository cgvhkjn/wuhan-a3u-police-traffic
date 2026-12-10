"""04-02 本地复核看板 + WH-B1/WH-B2 后端服务（FastAPI）。

接口分层（重要）：看板只调用 `MissionOrchestrator` 的公开方法，绝不直接调用
`src/adapters/` 的硬件接口，否则会绕过状态机的合规仲裁与急停联锁。
`orchestrator` 允许为 None，此时看板退化为"日志与知识库只读模式"，
用于没有真机/未完成集成的联调阶段。
"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from contracts.models import HallQueryRequest, QueueCallRecord

_TEMPLATE_DIR = Path(__file__).parent / "templates"


def _now_ms() -> int:
    return int(time.time() * 1000)


class HallQueryBody(BaseModel):
    query_text: str = Field(min_length=1, max_length=200)
    session_id: str = "dashboard"


class ManualCallBody(BaseModel):
    ticket_no: str = Field(min_length=1, max_length=16)
    window_id: str = Field(min_length=1, max_length=16)
    operator_id: str = Field(min_length=1, max_length=32)


class EstopBody(BaseModel):
    operator_id: str = Field(default="dashboard_operator", max_length=32)
    reason: str = Field(default="看板人工触发急停", max_length=100)


class RecoveryBody(BaseModel):
    operator_id: str = Field(default="dashboard_operator", max_length=32)
    note: str = Field(default="人工确认现场安全", max_length=200)


def create_app(
    *,
    orchestrator: Any = None,
    audit_store: Any = None,
    knowledge_base: Any = None,
    queue_service: Any = None,
    live_interval_s: float = 2.0,
) -> FastAPI:
    app = FastAPI(
        title="车管大厅复核看板",
        description="元苼具身智能挑战赛·武汉赛区赛题3：本地化复核看板与大厅业务后端",
        version="0.1.0",
    )
    app.state.orchestrator = orchestrator
    app.state.audit_store = audit_store
    app.state.knowledge_base = knowledge_base
    app.state.queue_service = queue_service
    app.state.live_interval_s = max(0.5, float(live_interval_s))

    def _invoke(fn: Any, *args: Any, **kwargs: Any) -> Any:
        """把状态机的运行时拒绝（急停锁定、人工接管）翻译成 409，而不是 500。"""
        try:
            return fn(*args, **kwargs)
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    def _require_orchestrator() -> Any:
        if app.state.orchestrator is None:
            raise HTTPException(
                status_code=503,
                detail="编排器未装配：当前为只读看板模式，请注入 MissionOrchestrator 后再操作",
            )
        return app.state.orchestrator

    # ---- 页面 -------------------------------------------------------------

    @app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        page = _TEMPLATE_DIR / "index.html"
        return HTMLResponse(page.read_text(encoding="utf-8"))

    # ---- 健康与状态 -------------------------------------------------------

    @app.get("/api/health")
    def health() -> dict[str, Any]:
        store = app.state.audit_store
        kb = app.state.knowledge_base
        return {
            "status": "ok",
            "orchestrator_bound": app.state.orchestrator is not None,
            "audit_store": bool(store and store.health_check()),
            "audit_stats": store.stats() if store else {},
            "kb_docs": getattr(kb, "doc_count", 0),
            "queue_pending": (
                app.state.queue_service.pending_manual_count()
                if app.state.queue_service
                else 0
            ),
        }

    @app.get("/api/site")
    def site_info() -> dict[str, Any]:
        orch = app.state.orchestrator
        if orch is None:
            return {"site_id": "", "windows": []}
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
        base: dict[str, Any] = {
            "scene": "UNBOUND",
            "control_owner": "UNKNOWN",
            "pending_audit_logs": store.pending_count() if store else 0,
            "metrics": {},
        }
        if app.state.orchestrator is not None:
            base.update(app.state.orchestrator.get_runtime_snapshot())
        if store:
            base["audit_stats"] = store.stats()
        return base

    # ---- WH-B1 大厅问答 ---------------------------------------------------

    @app.post("/api/hall/query")
    def hall_query(body: HallQueryBody) -> dict[str, Any]:
        orch = _require_orchestrator()
        req = HallQueryRequest(
            query_text=body.query_text, session_id=body.session_id, timestamp_ms=_now_ms()
        )
        result = _invoke(orch.handle_hall_query, req)
        return {
            "answer_text": result.answer_text,
            "confidence": result.confidence,
            "matched_doc_ids": result.matched_doc_ids,
            "checklist_items": result.checklist_items,
            "needs_human_review": result.needs_human_review,
            "fallback_reason": result.fallback_reason,
        }

    # ---- WH-B2 双源叫号 ---------------------------------------------------

    @app.post("/api/queue/manual")
    def queue_manual(body: ManualCallBody) -> dict[str, Any]:
        queue = app.state.queue_service
        if queue is None:
            raise HTTPException(status_code=503, detail="叫号服务未装配")
        try:
            record = queue.submit_manual_call(
                ticket_no=body.ticket_no,
                window_id=body.window_id,
                operator_id=body.operator_id,
                timestamp_ms=_now_ms(),
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return _record_payload(record, pending=queue.pending_manual_count())

    @app.post("/api/queue/next")
    def queue_next() -> JSONResponse:
        orch = _require_orchestrator()
        record = _invoke(orch.handle_queue_call, _now_ms())
        if record is None:
            return JSONResponse({"called": False, "detail": "当前没有待叫号票号"})
        return JSONResponse({"called": True, **_record_payload(record)})

    @app.get("/api/queue/status")
    def queue_status() -> dict[str, Any]:
        queue = app.state.queue_service
        if queue is None:
            raise HTTPException(status_code=503, detail="叫号服务未装配")
        return {
            "api_enabled": queue.api_enabled,
            "pending_manual": queue.pending_manual_count(),
            "last_source": queue.last_source.value if queue.last_source else None,
            "last_error": queue.last_error,
        }

    # ---- 04-02 日志与复核 -------------------------------------------------

    @app.get("/api/audit/recent")
    def audit_recent(limit: int = 30, only_pending: bool = False) -> dict[str, Any]:
        store = app.state.audit_store
        if store is None:
            raise HTTPException(status_code=503, detail="日志库未装配")
        return {
            "stats": store.stats(),
            "items": store.query_recent(limit=limit, only_pending=only_pending),
        }

    @app.post("/api/audit/sync")
    def audit_sync() -> dict[str, Any]:
        store = app.state.audit_store
        if store is None:
            raise HTTPException(status_code=503, detail="日志库未装配")
        synced = store.sync_pending()
        return {"synced": synced, "pending": store.pending_count()}

    # ---- 安全：急停与恢复（仅经编排器） -----------------------------------

    @app.post("/api/estop")
    def estop(body: EstopBody) -> dict[str, Any]:
        orch = _require_orchestrator()
        _invoke(
            orch.trigger_estop,
            reason=body.reason,
            now_ms=_now_ms(),
            operator_id=body.operator_id,
        )
        return {"scene": orch.scene.value, "control_owner": orch.control_owner.value}

    @app.post("/api/recovery")
    def recovery(body: RecoveryBody) -> dict[str, Any]:
        orch = _require_orchestrator()
        ok = _invoke(
            orch.confirm_recovery,
            operator_id=body.operator_id,
            note=body.note,
            now_ms=_now_ms(),
        )
        return {
            "recovered": ok,
            "scene": orch.scene.value,
            "control_owner": orch.control_owner.value,
        }

    # ---- 大屏实时推送 -----------------------------------------------------

    @app.websocket("/ws/live")
    async def live(ws: WebSocket) -> None:
        await ws.accept()
        interval = app.state.live_interval_s
        try:
            while True:
                store = app.state.audit_store
                payload: dict[str, Any] = {
                    "pending_audit_logs": store.pending_count() if store else 0,
                    "queue_pending": (
                        app.state.queue_service.pending_manual_count()
                        if app.state.queue_service
                        else 0
                    ),
                }
                if app.state.orchestrator is not None:
                    payload.update(app.state.orchestrator.get_runtime_snapshot())
                if store:
                    payload["audit_stats"] = store.stats()
                    payload["recent"] = store.query_recent(limit=8)
                await ws.send_json(payload)
                await asyncio.sleep(interval)
        except (WebSocketDisconnect, RuntimeError):
            return

    return app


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
    """按环境变量装配默认应用，供 `uvicorn dashboard.app:app` 直接启动。

    环境变量：
    - `AUDIT_DB`：SQLite 路径，默认 `runtime/audit.db`（已被 .gitignore 忽略）
    - `QUEUE_API_URL`：授权叫号接口地址，缺省时只走人工录入通道
    """
    from hall_service import (
        DualSourceQueueService,
        load_default_knowledge_base,
    )

    from .audit_store import SQLiteAuditLogStore

    db_path = os.environ.get("AUDIT_DB", "runtime/audit.db")
    store = SQLiteAuditLogStore(db_path)
    kb = load_default_knowledge_base()
    queue = DualSourceQueueService(
        api_url=os.environ.get("QUEUE_API_URL"),
        allowed_windows=_site_window_ids(os.environ.get("SITE_CONFIG", "configs/scene_template.yaml")),
    )
    return create_app(audit_store=store, knowledge_base=kb, queue_service=queue)


def _site_window_ids(config_path: str) -> list[str] | None:
    """从声明式站点配置读取窗口号，保证叫号录入的窗口号与现场一致；缺省时不做限制。"""
    try:
        from orchestrator import load_site_config

        return [w.window_id for w in load_site_config(config_path).windows] or None
    except Exception:  # noqa: BLE001 - 缺配置时降级为不限制窗口，不影响看板启动
        return None


app = build_default_app()