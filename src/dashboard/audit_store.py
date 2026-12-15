"""04-02 现场信息与任务回传：本地 SQLite 审计日志与断网补传。

本模块是编排层唯一强依赖的 Port（`REQUIRED_PORTS["audit_port"]`），必须做到：

- **幂等**：以 `event_id` 为主键，重复写入不产生重复记录（接口重试、补传重放都安全）；
- **断网可用**：默认单文件 SQLite + WAL，断网时只落盘不丢数据，网络恢复后按 `event_id` 去重补传；
- **可审计**：人工介入、转人工复核等环节如实留痕，不做美化。
"""

from __future__ import annotations

import json
import re
import sqlite3
import string
import threading
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import Any
from uuid import uuid4

from contracts.models import AuditLogEntry

_SCHEMA = """
CREATE TABLE IF NOT EXISTS audit_log (
    event_id              TEXT PRIMARY KEY,
    timestamp_ms          INTEGER NOT NULL,
    site_id               TEXT    NOT NULL,
    scene                 TEXT    NOT NULL,
    category              TEXT    NOT NULL,
    summary               TEXT    NOT NULL,
    result                TEXT    NOT NULL,
    trace_id              TEXT    NOT NULL DEFAULT '',
    snapshot_ref          TEXT    NOT NULL DEFAULT '',
    human_review_required INTEGER NOT NULL DEFAULT 0,
    human_annotation      TEXT    NOT NULL DEFAULT '',
    synced                INTEGER NOT NULL DEFAULT 0,
    metadata              TEXT    NOT NULL DEFAULT '{}',
    created_at_ms         INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_pending  ON audit_log (synced, timestamp_ms);
CREATE INDEX IF NOT EXISTS idx_audit_category ON audit_log (category, timestamp_ms);
CREATE TABLE IF NOT EXISTS review_ack (
    event_id TEXT PRIMARY KEY,
    operator_id TEXT NOT NULL,
    acknowledged_at_ms INTEGER NOT NULL
);
"""

_COLUMNS = (
    "event_id",
    "timestamp_ms",
    "site_id",
    "scene",
    "category",
    "summary",
    "result",
    "trace_id",
    "snapshot_ref",
    "human_review_required",
    "human_annotation",
    "synced",
    "metadata",
)

_REDACTED = "[已脱敏]"
_ASCII_EQUIVALENTS = {
    ord(char) + 0xFEE0: char for char in string.ascii_letters + string.digits + "-+"
}
_ASCII_EQUIVALENTS.update(str.maketrans({"　": " ", "‐": "-", "‑": "-", "–": "-"}))
_IDENTITY_PATTERN = re.compile(
    r"(?<![0-9])(?:[0-9][ -]?){17}[0-9X](?![0-9])"
    r"|(?<![0-9])(?:\+?86[ -]?)?1[3-9][ -]?[0-9](?:[ -]?[0-9]){8}(?![0-9])"
    r"|[京津沪渝冀豫云辽黑湘皖鲁新苏浙赣鄂桂甘晋蒙陕吉闽贵粤青藏川宁琼]"
    r"[ -]?[A-Z][ ·.-]?[A-Z0-9]{5,6}",
    re.IGNORECASE | re.ASCII,
)


class SQLiteAuditLogStore:
    """`AuditLogPort` 实现：本地留存 + 断网去重补传。"""

    def __init__(
        self,
        db_path: str | Path,
        *,
        syncer: Callable[[list[dict[str, Any]]], bool] | None = None,
        batch_size: int = 200,
        busy_timeout_ms: int = 3000,
    ) -> None:
        self._path = Path(db_path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._syncer = syncer
        self._batch_size = max(1, int(batch_size))
        self._lock = threading.Lock()
        self._sync_lock = threading.Lock()
        self._queue_receipts: ContextVar[list[AuditLogEntry] | None] = ContextVar(
            "queue_receipts", default=None
        )
        self._conn = sqlite3.connect(
            str(self._path), check_same_thread=False, timeout=busy_timeout_ms / 1000
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
        with self._conn:
            self._conn.executescript(_SCHEMA)

    # ---- AuditLogPort -----------------------------------------------------

    def append_event(self, entry: AuditLogEntry) -> bool:
        """按 `event_id` 幂等写入，返回是否为新写入记录。"""
        with self._lock, self._conn:
            inserted = self._insert_event(entry)
        captures = self._queue_receipts.get()
        if inserted and captures is not None and entry.category == "queue_call":
            captures.append(entry)
        return inserted

    @contextmanager
    def capture_queue_receipts(self) -> Iterator[list[AuditLogEntry]]:
        """捕获本次同步请求内已持久化的叫号审计，嵌套调用共享回执。"""
        current = self._queue_receipts.get()
        if current is not None:
            yield current
            return

        receipts: list[AuditLogEntry] = []
        token = self._queue_receipts.set(receipts)
        try:
            yield receipts
        finally:
            self._queue_receipts.reset(token)

    def _insert_event(self, entry: AuditLogEntry) -> bool:
        clean = _event_payload(entry)
        clean["metadata"] = json.dumps(clean["metadata"], ensure_ascii=False, sort_keys=True)
        columns = (*_COLUMNS, "created_at_ms")
        placeholders = ", ".join("?" for _ in columns)
        sql = (
            f"INSERT OR IGNORE INTO audit_log ({', '.join(columns)}) VALUES ({placeholders})"
        )
        cursor = self._conn.execute(sql, tuple(clean[column] for column in columns))
        return cursor.rowcount > 0

    def acknowledge_review(self, event_id: str, operator_id: str, now_ms: int) -> str:
        """确认工作人员已查看，保留原始事件和可补传的确认记录。"""
        operator_id = _redact_text(operator_id)
        with self._lock, self._conn:
            event = self._conn.execute(
                "SELECT site_id, scene FROM audit_log WHERE event_id = ? AND human_review_required = 1",
                (event_id,),
            ).fetchone()
            if event is None:
                return "not_found"
            change = self._conn.execute(
                "INSERT OR IGNORE INTO review_ack VALUES (?, ?, ?)",
                (event_id, operator_id, now_ms),
            )
            if not change.rowcount:
                return "already_acknowledged"
            self._insert_event(AuditLogEntry(
                event_id=f"review_ack:{event_id}", timestamp_ms=now_ms, site_id=event["site_id"],
                scene=event["scene"], category="review_ack", summary="工作人员确认已查看待复核事项",
                result="ACKNOWLEDGED", human_annotation=operator_id,
                metadata={"reviewed_event_id": event_id},
            ))
            return "acknowledged"

    def pending_count(self) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM audit_log WHERE synced = 0"
            ).fetchone()
        return int(row[0]) if row else 0

    def sync_pending(self) -> int:
        """把未同步记录交给 `syncer` 批量补传，成功则标记已同步并返回条数。

        未注入 `syncer`（纯离线运行）或补传抛异常时返回 0，记录继续留在本地，
        绝不删除——断网期间的作业留痕不能因为一次失败而上报"已同步"。
        """
        if self._syncer is None or not self._sync_lock.acquire(blocking=False):
            return 0
        try:
            return self._send_pending(self._syncer)
        finally:
            self._sync_lock.release()

    @property
    def sync_enabled(self) -> bool:
        return self._syncer is not None

    def _send_pending(self, syncer: Callable[[list[dict[str, Any]]], bool]) -> int:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM audit_log WHERE synced = 0 ORDER BY timestamp_ms, rowid LIMIT ?",
                (self._batch_size,),
            ).fetchall()
        if not rows:
            return 0
        payload = [self._row_to_dict(row) for row in rows]
        try:
            accepted = bool(syncer(payload))
        except Exception:  # noqa: BLE001 - 补传失败属于可预期网络异常，静默留存
            return 0
        if not accepted:
            return 0
        ids = [row["event_id"] for row in rows]
        placeholders = ", ".join("?" for _ in ids)
        with self._lock, self._conn:
            self._conn.execute(
                f"UPDATE audit_log SET synced = 1 WHERE event_id IN ({placeholders})", ids
            )
        return len(ids)

    def health_check(self) -> bool:
        """验证审计表能提交写事务，随同一事务清除探针记录。"""
        probe_id = f"health_probe:{uuid4().hex}"
        try:
            with self._lock, self._conn:
                self._conn.execute(
                    "INSERT INTO audit_log (event_id, timestamp_ms, site_id, scene, "
                    "category, summary, result, created_at_ms) "
                    "VALUES (?, 0, '', '', 'health_probe', '', '', 0)",
                    (probe_id,),
                )
                removed = self._conn.execute("DELETE FROM audit_log WHERE event_id = ?", (probe_id,))
                if removed.rowcount != 1:
                    raise sqlite3.OperationalError("审计写入探针未完成")
            return True
        except sqlite3.Error:
            return False

    # ---- 看板与压测用的只读查询 -------------------------------------------

    def query_recent(
        self, limit: int = 50, *, only_pending: bool = False, category: str | None = None,
        only_review: bool = False, include_review_status: bool = False,
    ) -> list[dict[str, Any]]:
        sql = "SELECT audit_log.*"
        if include_review_status:
            sql += (
                ", EXISTS (SELECT 1 FROM review_ack WHERE review_ack.event_id = audit_log.event_id) "
                "AS review_acknowledged"
            )
        sql += " FROM audit_log"
        clauses: list[str] = []
        params: list[Any] = []
        if only_pending:
            clauses.append("synced = 0")
        if only_review:
            clauses.append("human_review_required = 1")
            clauses.append("event_id NOT IN (SELECT event_id FROM review_ack)")
        if category:
            clauses.append("category = ?")
            params.append(category)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY timestamp_ms DESC, rowid DESC LIMIT ?"
        params.append(max(1, int(limit)))
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [self._row_to_dict(row) for row in rows]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            total = self._conn.execute("SELECT COUNT(*) FROM audit_log").fetchone()[0]
            pending = self._conn.execute(
                "SELECT COUNT(*) FROM audit_log WHERE synced = 0"
            ).fetchone()[0]
            review = self._conn.execute(
                "SELECT COUNT(*) FROM audit_log WHERE human_review_required = 1 "
                "AND event_id NOT IN (SELECT event_id FROM review_ack)"
            ).fetchone()[0]
        return {"total": int(total), "pending": int(pending), "human_review": int(review)}

    def pending_entries(self, limit: int = 50) -> list[dict[str, Any]]:
        return self.query_recent(limit=limit, only_pending=True)

    # ---- 生命周期 ---------------------------------------------------------

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def __enter__(self) -> SQLiteAuditLogStore:  # noqa: PYI034 - py3.10 无需引入 typing_extensions
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        data = dict(row)
        try:
            data["metadata"] = json.loads(data.get("metadata") or "{}")
        except json.JSONDecodeError:
            data["metadata"] = {}
        data["human_review_required"] = bool(data.get("human_review_required"))
        data["synced"] = bool(data.get("synced"))
        if "review_acknowledged" in data:
            data["review_acknowledged"] = bool(data["review_acknowledged"])
        return _redact_event(data)


def replay_entries(entries: Iterable[AuditLogEntry]) -> list[dict[str, Any]]:
    """把若干条目转成补传载荷（供压测与离线对账脚本复用）。"""
    return [_event_payload(entry) for entry in entries]


def _event_payload(entry: AuditLogEntry) -> dict[str, Any]:
    data = entry.model_dump(mode="json")
    data["created_at_ms"] = entry.timestamp_ms
    return _redact_event(data)


def _redact_event(data: dict[str, Any]) -> dict[str, Any]:
    if data["category"] == "hall_query":
        data["summary"] = "大厅咨询（已省略原文）"
    for field in ("summary", "result", "trace_id", "snapshot_ref", "human_annotation"):
        data[field] = _redact_text(data[field])
    data["metadata"] = _redact_metadata(data["metadata"])
    return data


def _redact_metadata(value: Any) -> Any:
    if isinstance(value, dict):
        return {_redact_text(key): _redact_metadata(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_redact_metadata(item) for item in value]
    if isinstance(value, str):
        return _redact_text(value)
    if type(value) is int and _IDENTITY_PATTERN.fullmatch(str(value)):
        return _REDACTED
    return value


def _redact_text(value: str) -> str:
    # 仅按等长映射匹配全角字符，保留原文中未匹配的文字和标点。
    parts = []
    end = 0
    for match in _IDENTITY_PATTERN.finditer(value.translate(_ASCII_EQUIVALENTS)):
        parts.extend((value[end:match.start()], _REDACTED))
        end = match.end()
    parts.append(value[end:])
    return "".join(parts)
