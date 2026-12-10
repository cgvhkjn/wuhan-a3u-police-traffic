"""WH-B2 车管所双源叫号：授权测试接口 + 工作人员后台人工录入。

合规与工程约束：

- 叫号内容只允许是**票号 + 窗口号**，不承载姓名、身份证、手机号等个人身份信息；
  票号做字符白名单校验，防止把真实个人信息误录进日志与播报。
- 授权接口不可达（赛场断网常态）时必须无感降级到人工录入队列，不能阻塞大厅作业。
- 同一票号在 `dedup_window_ms` 内重复推送只叫一次，避免接口重试导致重复播报。
"""

from __future__ import annotations

import re
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable
from typing import Any

from contracts.models import QueueCallRecord, QueueSource

_TICKET_PATTERN = re.compile(r"^[A-Za-z0-9\-_]{1,16}$")
_WINDOW_PATTERN = re.compile(r"^[A-Za-z0-9\-_]{1,16}$")


class QueueValidationError(ValueError):
    """票号/窗口号不符合规范（含疑似个人身份信息）。"""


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
        self._api_url = api_url or None
        self._timeout_s = max(0.2, float(timeout_s))
        self._dedup_window_ms = max(0, int(dedup_window_ms))
        self._allowed_windows = set(allowed_windows) if allowed_windows else None
        self._max_manual = max(1, int(max_manual_pending))
        self._clock = clock or _default_clock
        self._manual: deque[QueueCallRecord] = deque()
        self._recent: dict[str, int] = {}
        self._lock = threading.RLock()
        self.last_source: QueueSource | None = None
        self.last_error: str = ""
        self._api_ok = True

    # ---- QueueCallPort ----------------------------------------------------

    def fetch_next_call(self) -> QueueCallRecord | None:
        """优先拉取授权接口的下一位，失败则从人工录入队列出队。"""
        record = self._fetch_from_api()
        if record is None:
            record = self._pop_manual()
        if record is None:
            return None
        with self._lock:
            self.last_source = record.source
            self._recent[record.ticket_no] = record.timestamp_ms
        return record

    def submit_manual_call(
        self, ticket_no: str, window_id: str, operator_id: str, timestamp_ms: int
    ) -> QueueCallRecord:
        """工作人员后台录入叫号（断网/接口故障时的兜底通道）。"""
        ticket = (ticket_no or "").strip()
        window = (window_id or "").strip()
        operator = (operator_id or "").strip() or "unknown_operator"
        if not _TICKET_PATTERN.match(ticket):
            raise QueueValidationError(
                "票号仅允许 1-16 位字母、数字、短横线或下划线；请勿录入姓名、身份证或手机号"
            )
        if not _WINDOW_PATTERN.match(window):
            raise QueueValidationError("窗口号仅允许 1-16 位字母、数字、短横线或下划线")
        if self._allowed_windows is not None and window not in self._allowed_windows:
            raise QueueValidationError(f"窗口号 {window} 不在本站点配置的窗口列表内")

        record = QueueCallRecord(
            ticket_no=ticket,
            window_id=window,
            source=QueueSource.MANUAL,
            timestamp_ms=int(timestamp_ms),
            operator_id=operator,
        )
        with self._lock:
            if any(item.ticket_no == ticket for item in self._manual):
                raise QueueValidationError(f"票号 {ticket} 已在人工队列中排队，请勿重复录入")
            if len(self._manual) >= self._max_manual:
                raise QueueValidationError("人工叫号队列已满，请先处理积压票号")
            self._manual.append(record)
        return record

    # ---- 扩展（看板/自检用） ----------------------------------------------

    def pending_manual_count(self) -> int:
        with self._lock:
            return len(self._manual)

    def recent_calls(self) -> dict[str, int]:
        with self._lock:
            return dict(self._recent)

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
        try:
            import httpx
        except ImportError:  # pragma: no cover - httpx 缺失时静默降级
            self.last_error = "httpx 未安装，授权接口不可用，已降级人工叫号"
            self._api_ok = False
            return None

        try:
            with httpx.Client(timeout=self._timeout_s) as client:
                resp = client.get(self._api_url)
                resp.raise_for_status()
                payload: Any = resp.json()
        except Exception as exc:  # noqa: BLE001 - 任何网络异常都必须降级而非中断作业
            self._api_ok = False
            self.last_error = f"授权叫号接口不可达：{type(exc).__name__}"
            return None

        record = self._parse_payload(payload)
        if record is None:
            return None
        if self._is_duplicate(record.ticket_no, record.timestamp_ms):
            return None
        self._api_ok = True
        self.last_error = ""
        return record

    def _parse_payload(self, payload: Any) -> QueueCallRecord | None:
        if not isinstance(payload, dict):
            return None
        body = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        ticket = str(body.get("ticket_no") or body.get("ticketNo") or "").strip()
        window = str(body.get("window_id") or body.get("windowId") or "").strip()
        if not ticket or not window:
            return None
        if not _TICKET_PATTERN.match(ticket) or not _WINDOW_PATTERN.match(window):
            self.last_error = "授权接口返回的票号/窗口号格式不合规，已丢弃"
            return None
        if self._allowed_windows is not None and window not in self._allowed_windows:
            self.last_error = f"授权接口返回未知窗口 {window}，已丢弃"
            return None
        return QueueCallRecord(
            ticket_no=ticket,
            window_id=window,
            source=QueueSource.API,
            timestamp_ms=int(body.get("timestamp_ms") or self._clock()),
            operator_id=str(body.get("operator_id") or ""),
        )

    def _pop_manual(self) -> QueueCallRecord | None:
        with self._lock:
            while self._manual:
                record = self._manual.popleft()
                if not self._is_duplicate(record.ticket_no, record.timestamp_ms):
                    return record
        return None

    def _is_duplicate(self, ticket_no: str, timestamp_ms: int) -> bool:
        with self._lock:
            last = self._recent.get(ticket_no)
        if last is None:
            return False
        return abs(timestamp_ms - last) <= self._dedup_window_ms