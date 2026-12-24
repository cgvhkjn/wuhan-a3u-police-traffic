"""WH-B2 车管所双源叫号：授权测试接口 + 工作人员后台人工录入。

合规与工程约束：

- 叫号内容只允许是**票号 + 窗口号**，不承载姓名、身份证、手机号等个人身份信息；
  票号做字符白名单校验，防止把真实个人信息误录进日志与播报。
- 授权接口不可达（赛场断网常态）时必须无感降级到人工录入队列，不能阻塞大厅作业。
- 同一票号在 `dedup_window_ms` 内重复推送只叫一次，避免接口重试导致重复播报。
"""

from __future__ import annotations

import json
import re
import sqlite3
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field
from typing import Any, Literal, Protocol
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener
from uuid import uuid4

from contracts.models import AuditLogEntry, QueueCallRecord, QueueSource

_TICKET_PATTERN = re.compile(r"^[A-Za-z0-9\-_]{1,16}$")
_WINDOW_PATTERN = re.compile(r"^[A-Za-z0-9\-_]{1,16}$")
_STAFF_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,31}")
_MAX_RESPONSE_BYTES = 8192


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


_open_queue_endpoint = build_opener(ProxyHandler({}), _NoRedirect()).open


def _is_ticket(value: str) -> bool:
    # 统计数字总量，避免带分隔符的手机号被误当作票号。
    return bool(_TICKET_PATTERN.fullmatch(value)) and sum(ch.isdigit() for ch in value) < 11


class QueueValidationError(ValueError):
    """票号/窗口号不符合规范（含疑似个人身份信息）。"""


RetryReason = Literal["AUDIO_FAIL", "INTERRUPTED", "UNCONFIRMED"]


@dataclass
class QueueAttempt:
    retry_ticket: str | None = None
    record: QueueCallRecord | None = None
    require_receipt: bool = False
    settled_retry_reason: RetryReason | None = None
    fetching: bool = False
    retry_round_id: str | None = None
    round_id: str = field(default_factory=lambda: uuid4().hex)
    receipt: AuditLogEntry | None = None
    site_id: str = ""
    finish_reported: bool = False
    proposed_retry_reason: RetryReason | None = None
    proposed_audit_event_id: str | None = None
    receipt_invalid: bool = False
    settlement_conflict: bool = False
    settled_audit_event_id: str | None = None


@dataclass(frozen=True)
class PendingQueueRetry:
    record: QueueCallRecord
    status: RetryReason
    round_id: str
    audit_event_id: str | None


class QueueRecoveryStore(Protocol):
    def load_queue_recovery(
        self, site_id: str, *, include_active: bool = True,
    ) -> list[PendingQueueRetry]: ...

    def load_manual_calls(self, site_id: str) -> list[QueueCallRecord]: ...

    def save_manual_calls(
        self, site_id: str, records: Iterable[QueueCallRecord], *, max_pending: int,
        now_ms: int, dedup_window_ms: int, allow_existing: bool = False,
    ) -> None: ...

    def load_recent_calls(self, site_id: str, now_ms: int, dedup_window_ms: int) -> dict[str, int]: ...

    def active_queue_tickets(self, site_id: str) -> set[str]: ...

    def capture_queue_receipts(self, attempt: QueueAttempt) -> AbstractContextManager[list[AuditLogEntry]]: ...

    def reserve_queue_round(
        self, site_id: str, pending: PendingQueueRetry, previous_round: str | None, *,
        now_ms: int, dedup_window_ms: int, require_manual: bool = False,
    ) -> None: ...

    def settle_queue_round(
        self, site_id: str, ticket_no: str, round_id: str, pending: PendingQueueRetry | None,
        *, called_at_ms: int | None = None, audit_event_id: str | None = None,
    ) -> PendingQueueRetry | None: ...

    def release_queue_round(self, round_id: str, *, completed: bool = False) -> None: ...

    def resolve_queue_round(
        self, entry: AuditLogEntry, pending: PendingQueueRetry, *, called_at_ms: int | None = None,
    ) -> None: ...


def _default_clock() -> int:
    return int(time.time() * 1000)


class DualSourceQueueService:
    """`QueueCallPort` 实现：先取授权接口，再落到人工录入兜底队列。"""

    def __init__(
        self,
        *,
        api_url: str | None = None,
        timeout_s: float = 1.5,
        dedup_window_ms: int = 30_000,
        allowed_windows: Iterable[str] | None = None,
        max_manual_pending: int = 100,
        clock: Callable[[], int] | None = None,
    ) -> None:
        if api_url:
            try:
                endpoint = urlsplit(api_url)
                valid = (
                    endpoint.scheme in {"http", "https"}
                    and bool(endpoint.hostname)
                    and endpoint.username is None
                    and (endpoint.port is None or endpoint.port > 0)
                )
            except ValueError:
                valid = False
            if not valid:
                raise ValueError("授权叫号接口必须是无内嵌凭据的有效 HTTP/HTTPS 地址")
        self._api_url = api_url or None
        self._timeout_s = max(0.2, float(timeout_s))
        self._dedup_window_ms = max(0, int(dedup_window_ms))
        self._allowed_windows = set(allowed_windows) if allowed_windows else None
        self._max_manual = max(1, int(max_manual_pending))
        self._clock = clock or _default_clock
        self._manual: deque[QueueCallRecord] = deque()
        # 保存原始事件时间和本机接收时间，异源时钟偏差不影响去重。
        self._recent: dict[str, tuple[int, int]] = {}
        self._persisted_recent: dict[str, int] = {}
        self._active_elsewhere: set[str] = set()
        self._in_flight: dict[str, QueueAttempt] = {}
        self._retry: dict[str, PendingQueueRetry] = {}
        self._recovery_store: QueueRecoveryStore | None = None
        self._site_id = ""
        self._attempt: ContextVar[QueueAttempt | None] = ContextVar("queue_attempt", default=None)
        self._lock = threading.RLock()
        self.last_source: QueueSource | None = None
        self.last_error: str = ""
        self._api_ok = True

    @property
    def recovery_site_id(self) -> str:
        """当前队列已绑定的恢复站点 ID（未绑定为空串）。"""
        with self._lock:
            return self._site_id

    @property
    def recovery_store(self) -> QueueRecoveryStore | None:
        """当前队列已绑定的持久化恢复存储实例。"""
        with self._lock:
            return self._recovery_store

    def bind_recovery_store(self, site_id: str, store: QueueRecoveryStore) -> None:
        """在取票前恢复本站待核对轮次。同一队列实例只服务一个站点。"""
        if not site_id:
            raise ValueError("恢复叫号需要站点 ID")
        with self._lock:
            if self._recovery_store is store and self._site_id == site_id:
                return
            if self._recovery_store is not None or self._in_flight or self._retry:
                raise ValueError("请用新的叫号队列实例绑定本站恢复存储")
            store.load_queue_recovery(site_id, include_active=False)
            if self._manual:
                store.save_manual_calls(
                    site_id, self._manual, max_pending=self._max_manual,
                    now_ms=self._clock(), dedup_window_ms=self._dedup_window_ms, allow_existing=True,
                )
            self._site_id = site_id
            self._recovery_store = store
            self._refresh_persisted()

    # ---- QueueCallPort ----------------------------------------------------

    def fetch_next_call(self) -> QueueCallRecord | None:
        """优先拉取授权接口的下一位，失败则从人工录入队列出队。"""
        attempt = self._attempt.get()
        with self._lock:
            self._assert_unclaimed(attempt)
            self._refresh_persisted()
            if attempt is not None:
                if attempt.retry_ticket is not None:
                    retry = self._retry_for_round(attempt.retry_ticket, attempt.retry_round_id)
                    if retry is None:
                        return None
                    return self._claim(retry.record, attempt, previous_round=retry.round_id)
                # 授权接口在锁外拉取，同一次认领期间仍只允许一个调用取票。
                attempt.fetching = True
        try:
            api_record = self._fetch_from_api()
            with self._lock:
                self._expire_recent()
                self._refresh_persisted()
                record = api_record
                if record is None or self._is_reserved(record.ticket_no):
                    record = next((item for item in self._manual if not self._is_reserved(item.ticket_no)), None)
                return self._claim(
                    record, attempt, require_manual=record.source == QueueSource.MANUAL,
                ) if record is not None else None
        finally:
            if attempt is not None:
                with self._lock:
                    attempt.fetching = False

    def submit_manual_call(
        self, ticket_no: str, window_id: str, operator_id: str, timestamp_ms: int
    ) -> QueueCallRecord:
        """工作人员后台录入叫号（断网/接口故障时的兜底通道）。"""
        record = self._manual_record(ticket_no, window_id, operator_id, timestamp_ms)
        ticket = record.ticket_no
        with self._lock:
            self._expire_recent()
            self._refresh_persisted()
            if ticket in self._in_flight or ticket in self._active_elsewhere:
                raise QueueValidationError("该票正在处理，请等待播报结果")
            if ticket in self._retry:
                raise QueueValidationError("该票已保留，请在待重试列表核对后操作")
            if ticket in self._recent or ticket in self._persisted_recent:
                raise QueueValidationError("该票近期已叫号，请勿重复录入")
            if any(item.ticket_no == ticket for item in self._manual):
                raise QueueValidationError(f"票号 {ticket} 已在人工队列中排队，请勿重复录入")
            if len(self._manual) >= self._max_manual:
                raise QueueValidationError("人工叫号队列已满，请先处理积压票号")
            if self._recovery_store is not None:
                self._recovery_store.save_manual_calls(
                    self._site_id, [record], max_pending=self._max_manual,
                    now_ms=self._clock(), dedup_window_ms=self._dedup_window_ms,
                )
            self._manual.append(record)
        return record

    def _manual_record(
        self, ticket_no: str, window_id: str, operator_id: str, timestamp_ms: int
    ) -> QueueCallRecord:
        ticket = (ticket_no or "").strip()
        window = (window_id or "").strip()
        operator = (operator_id or "").strip() or "unknown_operator"
        if not _is_ticket(ticket):
            raise QueueValidationError(
                "票号仅允许 1-16 位字母、数字、短横线或下划线；请勿录入姓名、身份证或手机号"
            )
        if not _WINDOW_PATTERN.fullmatch(window):
            raise QueueValidationError("窗口号仅允许 1-16 位字母、数字、短横线或下划线")
        if self._allowed_windows is not None and window not in self._allowed_windows:
            raise QueueValidationError(f"窗口号 {window} 不在本站点配置的窗口列表内")
        if not _STAFF_PATTERN.fullmatch(operator):
            raise QueueValidationError("操作员请输入字母开头的工作代号")

        return QueueCallRecord(
            ticket_no=ticket,
            window_id=window,
            source=QueueSource.MANUAL,
            timestamp_ms=int(timestamp_ms),
            operator_id=operator,
        )

    # ---- 扩展（看板/编排层共用） ------------------------------------------

    @contextmanager
    def track_attempt(
        self, retry_ticket: str | None = None, *, require_receipt: bool = False,
        retry_round_id: str | None = None,
    ) -> Iterator[QueueAttempt]:
        """跟踪本次同步叫号，嵌套调用共享认领，最外层退出后保留未确认票。"""
        current = self._attempt.get()
        if current is not None:
            if retry_ticket is not None and (
                retry_ticket != current.retry_ticket or retry_round_id != current.retry_round_id
            ):
                raise RuntimeError("同一次叫号不能切换待重试票号")
            yield current
            return

        attempt = QueueAttempt(
            retry_ticket=retry_ticket, require_receipt=require_receipt, retry_round_id=retry_round_id,
        )
        token = self._attempt.set(attempt)
        try:
            receipts = (
                self._recovery_store.capture_queue_receipts(attempt)
                if self._recovery_store is not None else nullcontext()
            )
            with receipts:
                yield attempt
        except BaseException:
            if attempt.proposed_retry_reason != "INTERRUPTED":
                attempt.settlement_conflict = True
            raise
        finally:
            self._attempt.reset(token)
            with self._lock:
                try:
                    reason, event_id = self._settlement_outcome(attempt)
                    self._settle_attempt(attempt, retry_reason=reason, audit_event_id=event_id)
                finally:
                    if self._recovery_store is not None and attempt.record is not None:
                        self._recovery_store.release_queue_round(attempt.round_id)

    def claim_manual_call(self, manual_call: QueueCallRecord) -> QueueCallRecord | None:
        """在本次叫号中认领直传票，已占用、待核对或近期已叫票返回空。"""
        attempt = self._attempt.get()
        if attempt is None or attempt.retry_ticket is not None:
            raise RuntimeError("直传票需在普通叫号跟踪中认领")
        if manual_call.source != QueueSource.MANUAL:
            raise QueueValidationError("直传票仅接受人工来源")
        record = self._manual_record(
            manual_call.ticket_no, manual_call.window_id,
            manual_call.operator_id, manual_call.timestamp_ms,
        )
        with self._lock:
            self._expire_recent()
            self._refresh_persisted()
            if self._is_reserved(record.ticket_no):
                return None
            self._assert_unclaimed(attempt)
            for pending in self._manual:
                if pending.ticket_no == record.ticket_no:
                    if pending.window_id != record.window_id:
                        raise QueueValidationError("直传窗口与已登记窗口不一致")
                    record = pending
                    break
            return self._claim(record, attempt)

    def finish_attempt(
        self, attempt: QueueAttempt, retry_reason: RetryReason | None = None,
        *, receipt_confirmed: bool = False, audit_event_id: str | None = None,
    ) -> None:
        """交接本次派发结果；最外层认领退出时统一核验并结算。"""
        with self._lock:
            record = attempt.record
            if record is None or self._in_flight.get(record.ticket_no) is not attempt:
                return
            if attempt.finish_reported:
                if attempt.proposed_retry_reason != retry_reason or (
                    audit_event_id is not None and attempt.proposed_audit_event_id not in (None, audit_event_id)
                ):
                    attempt.settlement_conflict = True
                elif audit_event_id is not None:
                    attempt.proposed_audit_event_id = audit_event_id
                return
            attempt.finish_reported = True
            attempt.proposed_retry_reason = retry_reason
            attempt.proposed_audit_event_id = audit_event_id
            if self._recovery_store is None and retry_reason in ("INTERRUPTED", "UNCONFIRMED"):
                # 保留无存储替身读取已报告失败原因的接口；实际票据仍由最外层结算。
                attempt.settled_retry_reason = retry_reason

    def _settlement_outcome(self, attempt: QueueAttempt) -> tuple[RetryReason | None, str | None]:
        if attempt.receipt_invalid or attempt.settlement_conflict:
            return "UNCONFIRMED", None
        reason = attempt.proposed_retry_reason if attempt.finish_reported else "UNCONFIRMED"
        if self._recovery_store is None and not attempt.require_receipt:
            return reason, None
        receipt = attempt.receipt
        if receipt is not None and receipt.result == (reason or "CALLED") and (
            attempt.proposed_audit_event_id is None or attempt.proposed_audit_event_id == receipt.event_id
        ):
            return reason, receipt.event_id
        return ("INTERRUPTED" if reason == "INTERRUPTED" and receipt is None else "UNCONFIRMED"), None

    def _settle_attempt(
        self, attempt: QueueAttempt, *, retry_reason: RetryReason | None, audit_event_id: str | None,
    ) -> None:
        record = attempt.record
        if record is None or self._in_flight.get(record.ticket_no) is not attempt:
            return
        pending = (
            PendingQueueRetry(record, retry_reason, attempt.round_id, audit_event_id)
            if retry_reason is not None else None
        )
        if self._recovery_store is not None:
            try:
                pending = self._recovery_store.settle_queue_round(
                    self._site_id, record.ticket_no, attempt.round_id, pending,
                    called_at_ms=self._clock() if pending is None else None,
                    audit_event_id=audit_event_id,
                )
                if pending is not None:
                    retry_reason, audit_event_id = pending.status, pending.audit_event_id
            except (sqlite3.Error, QueueValidationError):
                # 认领时已落盘为 UNCONFIRMED。写入失败时继续保留票并提示人工核对。
                self._retry[record.ticket_no] = PendingQueueRetry(
                    record, "UNCONFIRMED", attempt.round_id, audit_event_id,
                )
                del self._in_flight[record.ticket_no]
                attempt.settled_retry_reason = "UNCONFIRMED"
                raise
        del self._in_flight[record.ticket_no]
        if pending is None:
            self._mark_called(record)
        else:
            self._retry[record.ticket_no] = pending
        attempt.settled_retry_reason = retry_reason
        attempt.settled_audit_event_id = audit_event_id

    def resolve_retry(
        self, ticket_no: str, persist_resolution: Callable[[QueueCallRecord], None]
    ) -> QueueCallRecord | None:
        """现场确认未确认票已播报。审计持久化后再结案并纳入去重。"""
        if self._recovery_store is not None:
            raise QueueValidationError("持久化叫号请使用带原轮次和审计记录的结案入口")

        def complete(pending: PendingQueueRetry) -> None:
            persist_resolution(pending.record)

        return self._resolve_retry(ticket_no, None, complete)

    def resolve_retry_round(
        self, ticket_no: str, round_id: str | None,
        make_resolution: Callable[[PendingQueueRetry], AuditLogEntry],
    ) -> QueueCallRecord | None:
        store = self._recovery_store
        if store is None:
            raise RuntimeError("人工结案需要绑定本站恢复存储")

        def complete(pending: PendingQueueRetry) -> None:
            entry = make_resolution(pending)
            if entry.site_id != self._site_id:
                raise QueueValidationError("该待核对票据不属于本站")
            store.resolve_queue_round(entry, pending, called_at_ms=self._clock())

        return self._resolve_retry(ticket_no, round_id, complete)

    def _resolve_retry(
        self, ticket_no: str, round_id: str | None, persist_resolution: Callable[[PendingQueueRetry], None],
    ) -> QueueCallRecord | None:
        with self._lock:
            self._refresh_persisted()
            pending = self._retry_for_round(ticket_no, round_id)
            if pending is None:
                return None
            if pending.status != "UNCONFIRMED":
                raise QueueValidationError("只有播报状态未确认的票据支持人工结案")
            persist_resolution(pending)
            self._mark_called(pending.record)
            del self._retry[ticket_no]
            return pending.record

    def _retry_for_round(self, ticket_no: str, round_id: str | None) -> PendingQueueRetry | None:
        pending = self._retry.get(ticket_no)
        if pending is not None and (round_id is not None or self._recovery_store is not None) and round_id != pending.round_id:
            raise QueueValidationError("待核对票据的轮次已变化，请刷新后重新核对")
        return pending

    def pending_retries(self) -> list[tuple[QueueCallRecord, RetryReason]]:
        return [(pending.record, pending.status) for pending in self.pending_retry_details()]

    def pending_retry_details(self) -> list[PendingQueueRetry]:
        with self._lock:
            self._refresh_persisted()
            return list(self._retry.values())

    def pending_manual_count(self) -> int:
        with self._lock:
            self._refresh_persisted()
            return len(self._manual)

    def recent_calls(self) -> dict[str, int]:
        with self._lock:
            self._expire_recent()
            self._refresh_persisted()
            return {
                **self._persisted_recent, **{ticket: timestamp for ticket, (timestamp, _) in self._recent.items()},
            }

    def health_check(self) -> bool:
        """人工通道始终可用；授权接口只作附加能力，不可达不算故障。"""
        return True

    @property
    def api_enabled(self) -> bool:
        return self._api_url is not None

    # ---- 内部实现 ---------------------------------------------------------

    def _fetch_from_api(self) -> QueueCallRecord | None:
        if not self._api_url:
            return None
        # 用标准库发请求：赛题环境只需 pydantic + pyyaml 即可运行，不额外引入 HTTP 客户端依赖。
        try:
            request = Request(self._api_url, headers={"Accept": "application/json"})
            with _open_queue_endpoint(request, timeout=self._timeout_s) as response:
                raw = response.read(_MAX_RESPONSE_BYTES + 1)
                if len(raw) > _MAX_RESPONSE_BYTES:
                    self.last_error = "授权接口返回数据过长，已丢弃"
                    return None
                payload: Any = json.loads(raw.decode("utf-8"))
        except Exception as exc:  # noqa: BLE001 - 任何网络异常都必须降级而非中断作业
            self._api_ok = False
            self.last_error = f"授权叫号接口不可达：{type(exc).__name__}"
            return None

        record = self._parse_payload(payload)
        if record is None:
            return None
        self._api_ok = True
        self.last_error = ""
        return record

    def _parse_payload(self, payload: Any) -> QueueCallRecord | None:
        if not isinstance(payload, dict):
            return None
        body = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        raw_ticket = body.get("ticket_no")
        if raw_ticket is None or raw_ticket == "":
            raw_ticket = body.get("ticketNo")
        if raw_ticket is None:
            return None
        if not isinstance(raw_ticket, str):
            self.last_error = "授权接口返回的票号必须是字符串，已丢弃"
            return None
        ticket = raw_ticket.strip()
        window = str(body.get("window_id") or body.get("windowId") or "").strip()
        if not ticket or not window:
            return None
        if not _is_ticket(ticket) or not _WINDOW_PATTERN.fullmatch(window):
            self.last_error = "授权接口返回的票号/窗口号格式不合规，已丢弃"
            return None
        if self._allowed_windows is not None and window not in self._allowed_windows:
            self.last_error = f"授权接口返回未知窗口 {window}，已丢弃"
            return None
        raw_timestamp = body.get("timestamp_ms")
        try:
            if raw_timestamp is None:
                timestamp = self._clock()
            elif isinstance(raw_timestamp, bool) or not isinstance(raw_timestamp, (int, str)):
                raise ValueError("时间戳必须为整数")
            else:
                timestamp = int(raw_timestamp)
            if timestamp < 0:
                raise ValueError("时间戳不能为负数")
        except ValueError:
            self.last_error = "授权接口返回无效时间戳，已丢弃"
            return None
        return QueueCallRecord(
            ticket_no=ticket,
            window_id=window,
            source=QueueSource.API,
            timestamp_ms=timestamp,
        )

    @staticmethod
    def _assert_unclaimed(attempt: QueueAttempt | None) -> None:
        if attempt is not None:
            if attempt.record is not None:
                raise RuntimeError("本次叫号已经取得票据")
            if attempt.fetching:
                raise RuntimeError("本次叫号正在取票")

    def _claim(
        self, record: QueueCallRecord, attempt: QueueAttempt | None, *, previous_round: str | None = None,
        require_manual: bool = False,
    ) -> QueueCallRecord:
        ticket = record.ticket_no
        if self._recovery_store is not None:
            if attempt is None:
                raise QueueValidationError("持久化叫号必须在可核验轮次中认领")
            reservation = attempt
            reservation.site_id = self._site_id
            self._recovery_store.reserve_queue_round(
                self._site_id, PendingQueueRetry(record, "UNCONFIRMED", reservation.round_id, None),
                previous_round, now_ms=self._clock(), dedup_window_ms=self._dedup_window_ms,
                require_manual=require_manual,
            )
        if previous_round is not None:
            del self._retry[ticket]
        # 授权接口、人工队列和直传共用一次认领，认领后即移除同票的人工副本。
        self._manual = deque(item for item in self._manual if item.ticket_no != ticket)
        self.last_source = record.source
        if attempt is None:
            # 兼容直接调用 QueueCallPort 的既有调用方。
            self._mark_called(record)
        else:
            self._in_flight[ticket] = attempt
            attempt.record = record
        return record

    def _mark_called(self, record: QueueCallRecord) -> None:
        if self._dedup_window_ms:
            self._recent[record.ticket_no] = (record.timestamp_ms, time.monotonic_ns() // 1_000_000)

    def _is_reserved(self, ticket: str) -> bool:
        return (
            ticket in self._recent or ticket in self._persisted_recent or ticket in self._in_flight
            or ticket in self._retry or ticket in self._active_elsewhere
        )

    def _refresh_persisted(self) -> None:
        store = self._recovery_store
        if store is None:
            return
        pending = store.load_queue_recovery(self._site_id, include_active=False)
        self._active_elsewhere = store.active_queue_tickets(self._site_id)
        self._retry = {
            item.record.ticket_no: item for item in pending
            if item.record.ticket_no not in self._active_elsewhere
        }
        known = {item.ticket_no: item for item in self._manual}
        self._manual = deque(
            known[item.ticket_no] if known.get(item.ticket_no) == item else item
            for item in store.load_manual_calls(self._site_id)
        )
        self._persisted_recent = store.load_recent_calls(
            self._site_id, self._clock(), self._dedup_window_ms,
        )

    def _expire_recent(self) -> None:
        cutoff = time.monotonic_ns() // 1_000_000 - self._dedup_window_ms
        while self._recent:
            oldest = next(iter(self._recent))
            if self._recent[oldest][1] >= cutoff:
                break
            self._recent.pop(oldest)
