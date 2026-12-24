"""04-02 现场信息与任务回传：本地 SQLite 审计日志与断网补传。

本模块是编排层唯一强依赖的 Port（`REQUIRED_PORTS["audit_port"]`），必须做到：

- **幂等**：以 `event_id` 为主键，重复写入不产生重复记录（接口重试、补传重放都安全）；
- **断网可用**：默认单文件 SQLite + WAL，断网时只落盘不丢数据，网络恢复后按 `event_id` 去重补传；
- **可审计**：人工介入、转人工复核等环节如实留痕，不做美化。
"""

from __future__ import annotations

import json
import logging
import re
import sqlite3
import string
import threading
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, BinaryIO
from uuid import uuid4

from contracts.models import AuditLogEntry, QueueCallRecord, QueueSource
from hall_service.queue_service import PendingQueueRetry, QueueAttempt, QueueValidationError

from .queue_round_lock import close_round_lock, try_lock_round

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
CREATE TABLE IF NOT EXISTS queue_recovery (
    site_id TEXT NOT NULL,
    ticket_no TEXT NOT NULL,
    round_id TEXT NOT NULL,
    record TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('AUDIO_FAIL', 'INTERRUPTED', 'UNCONFIRMED')),
    audit_event_id TEXT,
    PRIMARY KEY (site_id, ticket_no)
);
CREATE TABLE IF NOT EXISTS queue_recovery_migration (site_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS queue_active (
    site_id TEXT NOT NULL,
    ticket_no TEXT NOT NULL,
    round_id TEXT NOT NULL UNIQUE,
    PRIMARY KEY (site_id, ticket_no)
);
CREATE TABLE IF NOT EXISTS queue_manual (
    site_id TEXT NOT NULL,
    ticket_no TEXT NOT NULL,
    record TEXT NOT NULL,
    PRIMARY KEY (site_id, ticket_no)
);
CREATE TABLE IF NOT EXISTS queue_recent (
    site_id TEXT NOT NULL,
    ticket_no TEXT NOT NULL,
    event_timestamp_ms INTEGER NOT NULL,
    completed_at_ms INTEGER NOT NULL,
    PRIMARY KEY (site_id, ticket_no)
);
CREATE TABLE IF NOT EXISTS queue_recent_migration (site_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS audit_reference (
    event_id TEXT PRIMARY KEY,
    round_id TEXT,
    ticket_no TEXT,
    prior_audit_event_id TEXT,
    reviewed_event_id TEXT
);
-- 区分旧版确认记录和缺失可信关联的新记录。
CREATE TABLE IF NOT EXISTS review_ack_verified (event_id TEXT PRIMARY KEY);
INSERT OR IGNORE INTO review_ack_verified (event_id)
SELECT ack.event_id FROM audit_reference AS r
JOIN review_ack AS ack ON ack.event_id = r.reviewed_event_id
JOIN audit_log AS a ON a.event_id = r.event_id
WHERE r.event_id = 'review_ack:' || ack.event_id
    AND a.category = 'review_ack' AND a.result = 'ACKNOWLEDGED';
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
_PUBLIC_COLUMNS = (*_COLUMNS, "created_at_ms")
_AUDIT_COLUMNS = ", ".join(f"a.{name}" for name in _PUBLIC_COLUMNS)
_LOGGER = logging.getLogger(__name__)

_REDACTED = "[已脱敏]"
_SYSTEM_EVENT_ID = re.compile(r"evt_[0-9a-f]{12}")
_QUEUE_ROUND_ID = re.compile(r"[0-9a-f]{32}")
_REFERENCE_COLUMNS = (
    "r.round_id AS verified_round, r.prior_audit_event_id AS verified_prior_event, "
    "r.reviewed_event_id AS verified_reviewed_event"
)
_AUDIT_FROM = " FROM audit_log AS a LEFT JOIN audit_reference AS r ON r.event_id = a.event_id"
_REVIEW_ACKNOWLEDGED = """EXISTS (
    SELECT 1 FROM review_ack AS ack
    JOIN audit_log AS confirmation ON confirmation.event_id = 'review_ack:' || ack.event_id
    LEFT JOIN audit_reference AS ref ON ref.event_id = confirmation.event_id
    LEFT JOIN review_ack_verified AS verified ON verified.event_id = ack.event_id
    WHERE ack.event_id = a.event_id AND confirmation.site_id = a.site_id
      AND confirmation.category = 'review_ack' AND confirmation.result = 'ACKNOWLEDGED'
      AND valid_review_reference(a.event_id, confirmation.metadata, ref.reviewed_event_id,
                                 verified.event_id IS NOT NULL)
)"""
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


class AuditConflictError(ValueError):
    """同一审计编号已被不匹配的记录占用。"""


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
        self._temporary_rounds = TemporaryDirectory(prefix="hall-rounds-") if str(db_path) == ":memory:" else None
        self._path = Path(db_path) if self._temporary_rounds is not None else Path(db_path).resolve()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._syncer = syncer
        self._batch_size = max(1, int(batch_size))
        self._lock = threading.Lock()
        self._sync_lock = threading.Lock()
        self._round_directory = (
            Path(self._temporary_rounds.name) if self._temporary_rounds is not None
            else self._path.with_name(self._path.name + ".queue-rounds")
        )
        self._round_locks: dict[str, BinaryIO] = {}
        self._queue_receipts: ContextVar[tuple[list[AuditLogEntry], QueueAttempt | None] | None] = ContextVar(
            "queue_receipts", default=None
        )
        self._hall_receipts: ContextVar[list[AuditLogEntry] | None] = ContextVar("hall_receipts", default=None)
        self._conn = sqlite3.connect(
            str(self._path), check_same_thread=False, timeout=busy_timeout_ms / 1000
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.create_function("valid_review_reference", 4, _valid_review_reference, deterministic=True)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute(f"PRAGMA busy_timeout={int(busy_timeout_ms)}")
        with self._conn:
            self._conn.executescript(_SCHEMA)

    # ---- AuditLogPort -----------------------------------------------------

    def append_event(self, entry: AuditLogEntry) -> bool:
        """按 `event_id` 幂等写入，返回是否为新写入记录。"""
        captured = self._queue_receipts.get() if entry.category == "queue_call" else None
        verified = False
        attempt = captured[1] if captured is not None else None
        with self._lock, self._conn:
            matches = False
            if attempt is not None and attempt.record is not None:
                active = self._conn.execute(
                    "SELECT 1 FROM queue_active AS a JOIN queue_recovery AS r "
                    "ON a.site_id = r.site_id AND a.ticket_no = r.ticket_no AND a.round_id = r.round_id "
                    "WHERE a.site_id = ? AND a.ticket_no = ? AND a.round_id = ?",
                    (attempt.site_id, attempt.record.ticket_no, attempt.round_id),
                ).fetchone()
                matches = bool(
                    active and attempt.round_id in self._round_locks
                    and not captured[0] and not attempt.receipt_invalid
                    and entry.site_id == attempt.site_id
                    and _SYSTEM_EVENT_ID.fullmatch(entry.event_id)
                    and _QUEUE_ROUND_ID.fullmatch(attempt.round_id)
                    and self._is_queue_receipt(entry, attempt.record, attempt.round_id)
                )
            references = {"round_id": attempt.round_id, "ticket_no": _redact_text(attempt.record.ticket_no)} if matches else None
            inserted = self._insert_event(entry, verified=references)
            if attempt is not None and attempt.record is not None:
                verified = inserted and matches
                self._conn.execute(
                    "UPDATE queue_recovery SET audit_event_id = ? "
                    "WHERE site_id = ? AND ticket_no = ? AND round_id = ?",
                    (entry.event_id if verified else None, attempt.site_id, attempt.record.ticket_no, attempt.round_id),
                )
                if verified:
                    self._conn.execute(
                        "INSERT INTO audit_reference (event_id, round_id, ticket_no) VALUES (?, ?, ?)",
                        (entry.event_id, attempt.round_id, attempt.record.ticket_no),
                    )
        if captured is not None:
            if inserted:
                captured[0].append(entry)
            if attempt is not None:
                attempt.receipt_invalid = attempt.receipt_invalid or not verified
                attempt.receipt = entry if verified else None
        if inserted and entry.category == "hall_query":
            hall_receipts = self._hall_receipts.get()
            if hall_receipts is not None:
                hall_receipts.append(entry)
        return inserted

    @contextmanager
    def capture_hall_receipts(self) -> Iterator[list[AuditLogEntry]]:
        receipts: list[AuditLogEntry] = []
        token = self._hall_receipts.set(receipts)
        try:
            yield receipts
        finally:
            self._hall_receipts.reset(token)

    @contextmanager
    def capture_queue_receipts(self, attempt: QueueAttempt | None = None) -> Iterator[list[AuditLogEntry]]:
        """捕获本次同步请求内已持久化的叫号审计，嵌套调用共享回执。"""
        current = self._queue_receipts.get()
        if current is not None:
            yield current[0]
            return

        receipts: list[AuditLogEntry] = []
        token = self._queue_receipts.set((receipts, attempt))
        try:
            yield receipts
        finally:
            self._queue_receipts.reset(token)

    @staticmethod
    def _is_queue_receipt(entry: AuditLogEntry, record: QueueCallRecord, round_id: str) -> bool:
        ticket = entry.metadata.get("ticket_no")
        if "ticket_no" not in entry.metadata:
            # 旧编排器未提供票号；仅在已持有的持久化轮次中兼容其固定摘要格式。
            match = re.match(r"叫号 ([A-Za-z0-9_-]{1,16}) -> ", entry.summary)
            ticket = match[1] if match else None
        return (
            ticket == record.ticket_no
            and ("round_id" not in entry.metadata or entry.metadata["round_id"] == round_id)
            and entry.metadata.get("window_id") == record.window_id
            and entry.metadata.get("source") == record.source.value
            and entry.result in ("CALLED", "AUDIO_FAIL", "INTERRUPTED", "UNCONFIRMED")
        )

    def _insert_event(
        self, entry: AuditLogEntry, *, verified: dict[str, str | None] | None = None,
    ) -> bool:
        clean = _event_payload(entry)
        if verified is not None:
            clean["metadata"].update(verified)
        clean["metadata"] = json.dumps(clean["metadata"], ensure_ascii=False, sort_keys=True)
        placeholders = ", ".join("?" for _ in _PUBLIC_COLUMNS)
        sql = (
            f"INSERT OR IGNORE INTO audit_log ({', '.join(_PUBLIC_COLUMNS)}) VALUES ({placeholders})"
        )
        cursor = self._conn.execute(sql, tuple(clean[column] for column in _PUBLIC_COLUMNS))
        return cursor.rowcount > 0

    # ---- 叫号轮次恢复 -----------------------------------------------------

    def load_queue_recovery(
        self, site_id: str, *, include_active: bool = True,
    ) -> list[PendingQueueRetry]:
        with self._lock, self._conn:
            migrated = self._conn.execute(
                "SELECT 1 FROM queue_recovery_migration WHERE site_id = ?", (site_id,),
            ).fetchone()
            if migrated is None:
                started = self._conn.execute(
                    "INSERT OR IGNORE INTO queue_recovery_migration VALUES (?)", (site_id,),
                )
                if started.rowcount:
                    self._recover_legacy_unconfirmed(site_id)
            recent_migrated = self._conn.execute(
                "SELECT 1 FROM queue_recent_migration WHERE site_id = ?", (site_id,),
            ).fetchone()
            if recent_migrated is None:
                started = self._conn.execute(
                    "INSERT OR IGNORE INTO queue_recent_migration VALUES (?)", (site_id,),
                )
                if started.rowcount:
                    self._recover_legacy_recent(site_id)
            if not include_active:
                self._recover_abandoned_rounds(site_id)
            rows = self._conn.execute(
                "SELECT record, status, round_id, audit_event_id FROM queue_recovery AS recovery "
                "WHERE site_id = ? AND (? OR NOT EXISTS (SELECT 1 FROM queue_active AS active "
                "WHERE active.round_id = recovery.round_id)) ORDER BY rowid", (site_id, include_active),
            ).fetchall()
        return [
            PendingQueueRetry(
                QueueCallRecord.model_validate_json(row["record"]),
                row["status"], row["round_id"], row["audit_event_id"],
            )
            for row in rows
        ]

    def _recover_abandoned_rounds(self, site_id: str) -> None:
        active = self._conn.execute(
            "SELECT round_id FROM queue_active WHERE site_id = ?", (site_id,),
        ).fetchall()
        for row in active:
            round_id = row["round_id"]
            if round_id in self._round_locks or not _QUEUE_ROUND_ID.fullmatch(round_id):
                continue
            try:
                lock = try_lock_round(self._round_directory, round_id)
            except OSError as exc:
                raise sqlite3.OperationalError("无法检查叫号轮次所有权") from exc
            if lock is None:
                continue
            try:
                self._conn.execute("DELETE FROM queue_active WHERE round_id = ?", (round_id,))
            finally:
                # 保留未确认票，后续必须经人工核对；不在这里重新发起播报。
                close_round_lock(lock)

    def active_queue_tickets(self, site_id: str) -> set[str]:
        with self._lock:
            return {
                row[0] for row in self._conn.execute(
                    "SELECT ticket_no FROM queue_active WHERE site_id = ?", (site_id,),
                )
            }

    def load_manual_calls(self, site_id: str) -> list[QueueCallRecord]:
        with self._lock:
            return [
                QueueCallRecord.model_validate_json(row[0]) for row in self._conn.execute(
                    "SELECT record FROM queue_manual WHERE site_id = ? ORDER BY rowid", (site_id,),
                )
            ]

    def load_recent_calls(self, site_id: str, now_ms: int, dedup_window_ms: int) -> dict[str, int]:
        if not dedup_window_ms:
            return {}
        with self._lock:
            return dict(self._conn.execute(
                "SELECT ticket_no, event_timestamp_ms FROM queue_recent "
                "WHERE site_id = ? AND completed_at_ms >= ?", (site_id, now_ms - dedup_window_ms),
            ).fetchall())

    def save_manual_calls(
        self, site_id: str, records: Iterable[QueueCallRecord], *, max_pending: int,
        now_ms: int, dedup_window_ms: int, allow_existing: bool = False,
    ) -> None:
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            for record in records:
                self._assert_queue_available(site_id, record.ticket_no, now_ms, dedup_window_ms)
                safe = record.model_copy(update={"operator_id": _redact_text(record.operator_id)})
                existing = self._conn.execute(
                    "SELECT record FROM queue_manual WHERE site_id = ? AND ticket_no = ?",
                    (site_id, record.ticket_no),
                ).fetchone()
                if existing is not None and allow_existing and QueueCallRecord.model_validate_json(existing[0]) == safe:
                    continue
                count = self._conn.execute(
                    "SELECT COUNT(*) FROM queue_manual WHERE site_id = ?", (site_id,),
                ).fetchone()[0]
                if count >= max_pending:
                    raise QueueValidationError("人工叫号队列已满，请先处理积压票号")
                inserted = self._conn.execute(
                    "INSERT OR IGNORE INTO queue_manual VALUES (?, ?, ?)",
                    (site_id, record.ticket_no, safe.model_dump_json()),
                )
                if inserted.rowcount != 1:
                    raise QueueValidationError("该票已在人工队列中排队，请勿重复录入")

    def _assert_queue_available(
        self, site_id: str, ticket_no: str, now_ms: int, dedup_window_ms: int,
    ) -> None:
        reserved = self._conn.execute(
            "SELECT 1 FROM queue_recovery WHERE site_id = ? AND ticket_no = ?",
            (site_id, ticket_no),
        ).fetchone()
        if reserved is not None:
            raise QueueValidationError("该票正在处理或待核对，请刷新")
        self._assert_not_recent(site_id, ticket_no, now_ms, dedup_window_ms)

    def _assert_not_recent(
        self, site_id: str, ticket_no: str, now_ms: int, dedup_window_ms: int,
    ) -> None:
        if dedup_window_ms and self._conn.execute(
            "SELECT 1 FROM queue_recent WHERE site_id = ? AND ticket_no = ? AND completed_at_ms >= ?",
            (site_id, ticket_no, now_ms - dedup_window_ms),
        ).fetchone():
            raise QueueValidationError("该票近期已叫号，请勿重复播报")

    def _record_completed(
        self, site_id: str, record: QueueCallRecord, called_at_ms: int,
    ) -> None:
        self._conn.execute(
            "INSERT INTO queue_recent VALUES (?, ?, ?, ?) ON CONFLICT (site_id, ticket_no) "
            "DO UPDATE SET event_timestamp_ms = excluded.event_timestamp_ms, "
            "completed_at_ms = MAX(queue_recent.completed_at_ms, excluded.completed_at_ms)",
            (site_id, record.ticket_no, record.timestamp_ms, called_at_ms),
        )

    def _recover_legacy_unconfirmed(self, site_id: str) -> None:
        # 旧版本只写审计，无法找回未写入审计的轮次。可识别的未确认票重新发放核对轮次。
        events = self._conn.execute(
            f"SELECT {_AUDIT_COLUMNS} FROM audit_log AS a "
            "WHERE a.site_id = ? AND a.category IN ('queue_call', 'queue_resolution') "
            "ORDER BY a.rowid", (site_id,),
        )
        unresolved: dict[str, PendingQueueRetry] = {}
        for event in events:
            row = self._row_to_dict(event)
            metadata = row["metadata"]
            if not isinstance(metadata, dict):
                continue
            ticket = metadata.get("ticket_no")
            if not isinstance(ticket, str):
                match = re.match(r"叫号 ([A-Za-z0-9_-]{1,16}) -> ", row["summary"])
                ticket = match[1] if match else ""
            if not ticket:
                continue
            unresolved.pop(ticket, None)
            window, source = metadata.get("window_id"), metadata.get("source")
            if row["result"] != "UNCONFIRMED" or not isinstance(window, str) or source not in ("manual", "api"):
                continue
            record = QueueCallRecord(
                ticket_no=ticket, window_id=window, source=QueueSource(source),
                timestamp_ms=row["timestamp_ms"], operator_id="unknown_operator" if source == "manual" else "",
            )
            round_id = metadata.get("round_id")
            unresolved[ticket] = PendingQueueRetry(
                record, "UNCONFIRMED",
                round_id if isinstance(round_id, str) and _QUEUE_ROUND_ID.fullmatch(round_id) else uuid4().hex,
                event["event_id"],
            )
        for pending in unresolved.values():
            self._write_queue_reservation(site_id, pending, None)

    def _recover_legacy_recent(self, site_id: str) -> None:
        events = self._conn.execute(
            "SELECT summary, metadata, timestamp_ms, category FROM audit_log WHERE site_id = ? "
            "AND ((category = 'queue_call' AND result = 'CALLED') "
            "OR (category = 'queue_resolution' AND result = 'RESOLVED')) ORDER BY rowid DESC",
            (site_id,),
        )
        for row in events:
            metadata = _decode_metadata(row["metadata"])
            if not isinstance(metadata, dict):
                continue
            ticket = metadata.get("ticket_no")
            if ticket is None and row["category"] == "queue_call":
                match = re.match(r"叫号 ([A-Za-z0-9_-]{1,16}) -> ", row["summary"])
                ticket = match[1] if match else None
            if not isinstance(ticket, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,16}", ticket):
                continue
            if sum(ch.isdigit() for ch in ticket) >= 11:
                continue
            # 旧协议仅记录请求时间。使用已有审计时间恢复去重，不捏造未留存的手工票。
            self._conn.execute(
                "INSERT OR IGNORE INTO queue_recent VALUES (?, ?, ?, ?)",
                (site_id, ticket, row["timestamp_ms"], row["timestamp_ms"]),
            )

    def reserve_queue_round(
        self, site_id: str, pending: PendingQueueRetry, previous_round: str | None, *,
        now_ms: int, dedup_window_ms: int, require_manual: bool = False,
    ) -> None:
        if not _QUEUE_ROUND_ID.fullmatch(pending.round_id):
            raise QueueValidationError("无效的叫号轮次")
        with self._lock:
            try:
                owner = try_lock_round(self._round_directory, pending.round_id)
            except OSError as exc:
                raise sqlite3.OperationalError("无法取得叫号轮次所有权") from exc
            if owner is None:
                raise QueueValidationError("该叫号轮次仍在处理中")
            try:
                with self._conn:
                    self._conn.execute("BEGIN IMMEDIATE")
                    self._recover_abandoned_rounds(site_id)
                    ticket_no = pending.record.ticket_no
                    self._assert_not_recent(site_id, ticket_no, now_ms, dedup_window_ms)
                    if require_manual:
                        manual = self._conn.execute(
                            "SELECT record FROM queue_manual WHERE site_id = ? AND ticket_no = ?",
                            (site_id, ticket_no),
                        ).fetchone()
                        expected = pending.record.model_copy(
                            update={"operator_id": _redact_text(pending.record.operator_id)},
                        )
                        if manual is None or QueueCallRecord.model_validate_json(manual[0]) != expected:
                            raise QueueValidationError("人工票已被其他操作处理，请刷新")
                    if self._conn.execute(
                        "SELECT 1 FROM queue_active WHERE site_id = ? AND ticket_no = ?", (site_id, ticket_no),
                    ).fetchone() or not self._write_queue_reservation(site_id, pending, previous_round):
                        raise QueueValidationError("待核对票据已被其他操作处理，请刷新")
                    self._conn.execute("INSERT INTO queue_active VALUES (?, ?, ?)",
                                       (site_id, ticket_no, pending.round_id))
                    self._conn.execute("DELETE FROM queue_manual WHERE site_id = ? AND ticket_no = ?",
                                       (site_id, ticket_no))
                self._round_locks[pending.round_id] = owner
            except BaseException:
                close_round_lock(owner)
                raise

    def _write_queue_reservation(
        self, site_id: str, pending: PendingQueueRetry, previous_round: str | None,
    ) -> bool:
        record = pending.record.model_copy(update={"operator_id": _redact_text(pending.record.operator_id)})
        values = (pending.round_id, record.model_dump_json(), pending.status, pending.audit_event_id)
        if previous_round is None:
            cursor = self._conn.execute(
                "INSERT OR IGNORE INTO queue_recovery VALUES (?, ?, ?, ?, ?, ?)",
                (site_id, record.ticket_no, *values),
            )
        else:
            cursor = self._conn.execute(
                "UPDATE queue_recovery SET round_id = ?, record = ?, status = ?, audit_event_id = ? "
                "WHERE site_id = ? AND ticket_no = ? AND round_id = ?",
                (*values, site_id, record.ticket_no, previous_round),
            )
        return cursor.rowcount == 1

    def settle_queue_round(
        self, site_id: str, ticket_no: str, round_id: str, pending: PendingQueueRetry | None,
        *, called_at_ms: int | None = None, audit_event_id: str | None = None,
    ) -> PendingQueueRetry | None:
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            self._assert_round_owner(site_id, ticket_no, round_id)
            row = self._conn.execute(
                "SELECT record, audit_event_id FROM queue_recovery WHERE site_id = ? AND ticket_no = ? AND round_id = ?",
                (site_id, ticket_no, round_id),
            ).fetchone()
            if row is None:
                raise QueueValidationError("待核对票据的轮次已变化，请刷新后重新核对")
            record = QueueCallRecord.model_validate_json(row["record"])
            expected = pending.status if pending is not None else "CALLED"
            event_id = pending.audit_event_id if pending is not None else audit_event_id
            needs_receipt = called_at_ms is not None or expected == "AUDIO_FAIL" or event_id is not None
            if needs_receipt and not self._round_receipt_exists(
                site_id, record, round_id, expected, event_id, row["audit_event_id"],
            ):
                pending = PendingQueueRetry(record, "UNCONFIRMED", round_id, None)
                called_at_ms = None
            if pending is None:
                self._delete_queue_round(site_id, ticket_no, round_id)
                if called_at_ms is not None:
                    self._record_completed(site_id, record, called_at_ms)
            else:
                changed = self._conn.execute(
                    "UPDATE queue_recovery SET status = ?, audit_event_id = ? "
                    "WHERE site_id = ? AND ticket_no = ? AND round_id = ?",
                    (pending.status, pending.audit_event_id, site_id, ticket_no, round_id),
                )
                if changed.rowcount != 1:
                    raise QueueValidationError("待核对票据的轮次已变化，请刷新后重新核对")
            self._conn.execute("DELETE FROM queue_active WHERE round_id = ?", (round_id,))
        self.release_queue_round(round_id, completed=True)
        return pending

    def _round_receipt_exists(
        self, site_id: str, record: QueueCallRecord, round_id: str, expected: str,
        event_id: str | None, linked_id: str | None,
    ) -> bool:
        if not event_id or event_id != linked_id or not _SYSTEM_EVENT_ID.fullmatch(event_id):
            return False
        row = self._conn.execute(
            "SELECT a.metadata FROM audit_log AS a JOIN audit_reference AS r ON a.event_id = r.event_id "
            "WHERE a.event_id = ? AND a.site_id = ? AND a.category = 'queue_call' AND a.result = ? "
            "AND r.round_id = ? AND r.ticket_no = ?",
            (event_id, site_id, expected, round_id, record.ticket_no),
        ).fetchone()
        metadata = _decode_metadata(row["metadata"]) if row is not None else None
        return isinstance(metadata, dict) and all(metadata.get(key) == value for key, value in {
            "round_id": round_id, "ticket_no": _redact_text(record.ticket_no),
            "source": record.source.value, "window_id": _redact_text(record.window_id),
        }.items())

    def _assert_round_owner(self, site_id: str, ticket_no: str, round_id: str) -> None:
        active = self._conn.execute(
            "SELECT round_id FROM queue_active WHERE site_id = ? AND ticket_no = ?", (site_id, ticket_no),
        ).fetchone()
        if active is not None and (active[0] != round_id or round_id not in self._round_locks):
            raise QueueValidationError("该叫号轮次由其他实例处理，请稍后核对")

    def release_queue_round(self, round_id: str, *, completed: bool = False) -> None:
        with self._lock:
            owner = self._round_locks.pop(round_id, None)
            if owner is not None:
                close_round_lock(owner, completed=completed)

    def _delete_queue_round(self, site_id: str, ticket_no: str, round_id: str) -> None:
        changed = self._conn.execute(
            "DELETE FROM queue_recovery WHERE site_id = ? AND ticket_no = ? AND round_id = ?",
            (site_id, ticket_no, round_id),
        )
        if changed.rowcount != 1:
            raise QueueValidationError("待核对票据的轮次已变化，请刷新后重新核对")

    def resolve_queue_round(
        self, entry: AuditLogEntry, pending: PendingQueueRetry, *, called_at_ms: int | None = None,
    ) -> None:
        if (
            entry.category != "queue_resolution" or entry.result != "RESOLVED"
            or not _QUEUE_ROUND_ID.fullmatch(pending.round_id)
        ):
            raise QueueValidationError("无效的叫号结案记录或轮次")
        with self._lock, self._conn:
            self._conn.execute("BEGIN IMMEDIATE")
            self._recover_abandoned_rounds(entry.site_id)
            removed = self._conn.execute(
                "DELETE FROM queue_recovery WHERE site_id = ? AND ticket_no = ? "
                "AND round_id = ? AND status = 'UNCONFIRMED' AND audit_event_id IS ? "
                "AND NOT EXISTS (SELECT 1 FROM queue_active WHERE round_id = queue_recovery.round_id)",
                (entry.site_id, pending.record.ticket_no, pending.round_id, pending.audit_event_id),
            )
            if removed.rowcount != 1:
                raise QueueValidationError("待核对票据的轮次已变化，请刷新后重新核对")
            prior = self._verified_queue_receipt(entry.site_id, pending)
            if not self._insert_event(
                entry, verified={"round_id": pending.round_id, "prior_audit_event_id": prior},
            ):
                raise sqlite3.OperationalError("结案审计写入未确认")
            self._conn.execute(
                "INSERT INTO audit_reference (event_id, round_id, prior_audit_event_id) VALUES (?, ?, ?)",
                (entry.event_id, pending.round_id, prior),
            )
            self._record_completed(entry.site_id, pending.record, called_at_ms if called_at_ms is not None else entry.timestamp_ms)

    def _verified_queue_receipt(self, site_id: str, pending: PendingQueueRetry) -> str | None:
        prior = pending.audit_event_id
        if prior is None or not _SYSTEM_EVENT_ID.fullmatch(prior):
            return None
        linked = self._conn.execute(
            "SELECT 1 FROM audit_reference AS r JOIN audit_log AS a ON a.event_id = r.event_id "
            "WHERE r.event_id = ? AND r.round_id = ? AND r.ticket_no = ? "
            "AND a.site_id = ? AND a.category = 'queue_call'",
            (prior, pending.round_id, pending.record.ticket_no, site_id),
        ).fetchone()
        return prior if linked is not None else None

    def acknowledge_review(
        self, event_id: str, operator_id: str, now_ms: int, *, site_id: str | None = None,
    ) -> str:
        """确认工作人员已查看，保留原始事件和可补传的确认记录。"""
        if site_id == "":
            return "not_found"
        operator_id = _redact_text(operator_id)
        with self._lock, self._conn:
            event = self._conn.execute(
                "SELECT site_id, scene FROM audit_log WHERE event_id = ? AND human_review_required = 1 "
                "AND (? IS NULL OR site_id = ?)", (event_id, site_id, site_id),
            ).fetchone()
            if event is None:
                return "not_found"
            change = self._conn.execute(
                "INSERT OR IGNORE INTO review_ack VALUES (?, ?, ?)",
                (event_id, operator_id, now_ms),
            )
            if not change.rowcount:
                if self._matches_review_ack(event_id, event["site_id"]):
                    return "already_acknowledged"
                raise AuditConflictError("原事项的复核审计编号存在冲突")
            ack = AuditLogEntry(
                event_id=f"review_ack:{event_id}", timestamp_ms=now_ms, site_id=event["site_id"],
                scene=event["scene"], category="review_ack", summary="工作人员确认已查看待复核事项",
                result="ACKNOWLEDGED", human_annotation=operator_id,
                metadata={"reviewed_event_id": event_id},
            )
            verified = {"reviewed_event_id": event_id} if _SYSTEM_EVENT_ID.fullmatch(event_id) else None
            if not self._insert_event(ack, verified=verified):
                raise AuditConflictError("原事项的复核审计编号存在冲突")
            if verified is not None:
                self._conn.execute(
                    "INSERT INTO audit_reference (event_id, reviewed_event_id) VALUES (?, ?)",
                    (ack.event_id, event_id),
                )
                self._conn.execute("INSERT INTO review_ack_verified (event_id) VALUES (?)", (event_id,))
            return "acknowledged"

    def _matches_review_ack(self, event_id: str, site_id: str) -> bool:
        existing = self._conn.execute(
            f"SELECT {_REVIEW_ACKNOWLEDGED} FROM audit_log AS a WHERE a.event_id = ? AND a.site_id = ?",
            (event_id, site_id),
        ).fetchone()
        return bool(existing and existing[0])

    def pending_count(self, *, site_id: str | None = None) -> int:
        if site_id == "":
            return 0
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) FROM audit_log WHERE synced = 0 AND (? IS NULL OR site_id = ?)",
                (site_id, site_id),
            ).fetchone()
        return int(row[0]) if row else 0

    def sync_pending(self, *, site_id: str | None = None) -> int:
        """把未同步记录交给 `syncer` 批量补传，成功则标记已同步并返回条数。

        未注入 `syncer`（纯离线运行）或补传抛异常时返回 0，记录继续留在本地，
        绝不删除——断网期间的作业留痕不能因为一次失败而上报"已同步"。
        """
        if site_id == "" or self._syncer is None or not self._sync_lock.acquire(blocking=False):
            return 0
        try:
            return self._send_pending(self._syncer, site_id=site_id)
        finally:
            self._sync_lock.release()

    @property
    def sync_enabled(self) -> bool:
        return self._syncer is not None

    def _send_pending(
        self, syncer: Callable[[list[dict[str, Any]]], bool], *, site_id: str | None = None,
    ) -> int:
        with self._lock:
            rows = self._conn.execute(
                f"SELECT {_AUDIT_COLUMNS}, " + _REFERENCE_COLUMNS + _AUDIT_FROM
                + " WHERE a.synced = 0 AND (? IS NULL OR a.site_id = ?) "
                "ORDER BY a.timestamp_ms, a.rowid LIMIT ?",
                (site_id, site_id, self._batch_size),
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
        only_review: bool = False, include_review_status: bool = False, site_id: str | None = None,
    ) -> list[dict[str, Any]]:
        if site_id == "":
            return []
        sql = f"SELECT {_AUDIT_COLUMNS}, " + _REFERENCE_COLUMNS
        if include_review_status:
            sql += f", {_REVIEW_ACKNOWLEDGED} AS review_acknowledged"
        sql += _AUDIT_FROM
        clauses: list[str] = []
        params: list[Any] = []
        if site_id is not None:
            clauses.append("a.site_id = ?")
            params.append(site_id)
        if only_pending:
            clauses.append("a.synced = 0")
        if only_review:
            clauses.append("a.human_review_required = 1")
            clauses.append(f"NOT {_REVIEW_ACKNOWLEDGED}")
        if category:
            clauses.append("a.category = ?")
            params.append(category)
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += " ORDER BY a.timestamp_ms DESC, a.rowid DESC LIMIT ?"
        params.append(max(1, int(limit)))
        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()
        return [self._row_to_dict(row) for row in rows]

    def stats(self, *, site_id: str | None = None) -> dict[str, Any]:
        if site_id == "":
            return {"total": 0, "pending": 0, "human_review": 0}
        with self._lock:
            total, pending, review = self._conn.execute(
                "SELECT COUNT(*), COALESCE(SUM(a.synced = 0), 0), "
                f"COALESCE(SUM(a.human_review_required = 1 AND NOT {_REVIEW_ACKNOWLEDGED}), 0) "
                "FROM audit_log AS a WHERE (? IS NULL OR a.site_id = ?)", (site_id, site_id),
            ).fetchone()
        return {"total": int(total), "pending": int(pending), "human_review": int(review)}

    def pending_entries(self, limit: int = 50) -> list[dict[str, Any]]:
        return self.query_recent(limit=limit, only_pending=True)

    # ---- 生命周期 ---------------------------------------------------------

    def close(self) -> None:
        with self._lock:
            if self._round_locks:
                raise RuntimeError("仍有活动的叫号轮次，须等待当前调用退出后关闭审计存储")
            self._conn.close()
            if self._temporary_rounds is not None:
                self._temporary_rounds.cleanup()

    def __enter__(self) -> SQLiteAuditLogStore:  # noqa: PYI034 - py3.10 无需引入 typing_extensions
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    @staticmethod
    def _row_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        fields = dict(row)
        data = {name: fields[name] for name in _PUBLIC_COLUMNS}
        raw_metadata = _decode_metadata(data["metadata"])
        data["metadata"] = raw_metadata
        data["human_review_required"] = bool(data["human_review_required"])
        data["synced"] = bool(data["synced"])
        if "review_acknowledged" in fields:
            data["review_acknowledged"] = bool(fields["review_acknowledged"])
        redacted = _redact_event(data)
        if not isinstance(raw_metadata, dict):
            return redacted
        target = redacted["metadata"]
        if data["category"] == "queue_call":
            _preserve_reference(target, raw_metadata, "round_id", fields.get("verified_round"), _QUEUE_ROUND_ID)
        if data["category"] == "queue_resolution" and data["result"] == "RESOLVED":
            _preserve_reference(target, raw_metadata, "round_id", fields.get("verified_round"), _QUEUE_ROUND_ID)
            _preserve_reference(
                target, raw_metadata, "prior_audit_event_id", fields.get("verified_prior_event"), _SYSTEM_EVENT_ID,
            )
        if data["category"] == "review_ack" and data["result"] == "ACKNOWLEDGED":
            reviewed = fields.get("verified_reviewed_event")
            if reviewed is not None:
                if data["event_id"] == f"review_ack:{reviewed}":
                    _preserve_reference(target, raw_metadata, "reviewed_event_id", reviewed, _SYSTEM_EVENT_ID)
                else:
                    _LOGGER.debug("审计关联与复核主键不一致")
        return redacted


def _valid_review_reference(
    event_id: str, raw_metadata: str | bytes | None, reference: str | None, requires_reference: bool,
) -> bool:
    metadata = _decode_metadata(raw_metadata)
    if not isinstance(metadata, dict):
        return False
    raw_id = metadata.get("reviewed_event_id")
    if requires_reference or reference is not None:
        return bool(_SYSTEM_EVENT_ID.fullmatch(event_id)) and reference == raw_id == event_id
    return raw_id == _redact_text(event_id)


def _decode_metadata(value: str | bytes | None) -> Any:
    try:
        return json.loads(value or "{}")
    except (ValueError, TypeError):
        return {}


def _preserve_reference(
    target: dict[str, Any], raw: dict[str, Any], field: str, verified: object, pattern: re.Pattern[str],
) -> None:
    if verified is None:
        return
    if isinstance(verified, str) and pattern.fullmatch(verified) and raw.get(field) == verified:
        target[field] = verified
    else:
        _LOGGER.debug("审计关联字段校验失败 %s", field)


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
    data["metadata"] = redact_payload(data["metadata"])
    return data


def redact_payload(value: Any) -> Any:
    """审计与看板推送共用的递归身份信息脱敏。"""
    if isinstance(value, dict):
        return {_redact_text(key): redact_payload(item) for key, item in value.items()}
    if isinstance(value, list):
        return [redact_payload(item) for item in value]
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
