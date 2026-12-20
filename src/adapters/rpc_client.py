"""AimDK V3.3 同步 HTTP JSON RPC 通信底座与轮询限流工具。

设计要点：
1. 默认仅依赖 Python 标准库（urllib.request），确保在未安装 httpx 的最小 CI 环境中 100% 可用；
2. 禁用系统 HTTP 代理与一切 3xx 自动重定向，直连机器人内网（10.42.10.x）并防范 SSRF 绕过；
3. 支持通过 transport 回调或可选外部客户端注入，方便离线单元测试与长连接复用；
4. 限制响应体最大字节数、捕获 http.client 异常，并将非 JSON 对象的 2xx 响应严格判为 ok=False。
"""

from __future__ import annotations

import http.client
import json
import logging
import math
import socket
import threading
import time
import urllib.error
import urllib.request
import weakref
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from functools import partial
from operator import methodcaller
from typing import Any, Callable

logger = logging.getLogger(__name__)

DEFAULT_MAX_RESPONSE_BYTES = 1024 * 1024  # 1 MiB


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """显式禁止所有 HTTP 3xx 自动重定向，防止局域网测试地址跳转到公网服务。"""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: Any,
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> None:
        return None


@dataclass(frozen=True)
class RpcResponse:
    """统一的 HTTP JSON RPC 响应封装。"""

    ok: bool
    status_code: int
    data: dict[str, Any] = field(default_factory=dict)
    error: str = ""


RpcTransport = Callable[[str, str, dict[str, Any] | None, float], RpcResponse]


class _PollWindow:
    """同一设备服务的调用窗口，不共享设备状态或业务回执。"""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.last: float | None = None
        self.interval = 0.0
        self.owner: object | None = None


_windows = weakref.WeakKeyDictionary()
_registry_lock = threading.Lock()


class MinIntervalGate:
    """基于单调时钟的最小调用间隔门控（用于兜底守卫 AimDK 轮询频控红线）。"""

    def __init__(
        self,
        min_interval_sec: float,
        monotonic_fn: Callable[[], float] | None = None,
    ) -> None:
        self._min_interval_sec = max(0.0, float(min_interval_sec))
        self._monotonic = monotonic_fn or time.monotonic
        self._window = _PollWindow()
        self._bound = False
        self._owner = object()

    def bind(self, client: AimDKRpcClient, url: str, minimum: float) -> None:
        """进程内按设备与 RPC 地址共享冷却期。模拟设备独立于真实设备。"""
        self._bound = True
        self._min_interval_sec = max(minimum, self._min_interval_sec)
        with _registry_lock:
            scope = client.poll_scope
            try:
                services = _windows.setdefault(scope, {})
            except TypeError:
                # 不可弱引用的测试传输保守地与真实地址共用窗口。
                services = _windows.setdefault(AimDKRpcClient, {})
            self._window = services.setdefault(url, _PollWindow())

    @property
    def min_interval_sec(self) -> float:
        return self._min_interval_sec

    def try_acquire(self) -> bool:
        """若已达到最小间隔则更新时间戳并返回 True，否则返回 False。"""
        window = self._window
        with window.lock:
            now = self._monotonic()
            if not math.isfinite(now):
                return False
            if window.last is not None:
                if now - window.last < max(window.interval, self._min_interval_sec):
                    return False
            window.owner = self._owner
            window.last = now
            window.interval = self._min_interval_sec
            return True

    def owns_latest(self) -> bool:
        """其他实例发起更新后，本实例不能继续沿用旧的健康结论。"""
        with self._window.lock:
            return self._window.owner is self._owner

    def reset(self) -> None:
        """只允许独立测试门控清空记录。"""
        with self._window.lock:
            if not self._bound:
                self._window.last = None


_CANCELLED = RpcResponse(False, 0, error="提交前已取消")


def _cancelled() -> RpcResponse:
    return _CANCELLED


# 延迟到调用时才读取接收方。CPython 的原生 methodcaller 在一次调用中完成查找和调用，
# 避免线程暂停时 Python 求值栈已经持有无法撤销的 send。这里不能改回先取函数再调用。
_deliver = methodcaller("receive")
_invoke = methodcaller("send")


class CancelScopeMixin:
    """同步动作和播报共用的任务撤销检查。"""

    def __init__(self) -> None:
        self._cancel_fn: ContextVar[Callable[[], bool] | None] = ContextVar(
            "command_cancel_fn", default=None
        )
        self._submission_ns: ContextVar[int | None] = ContextVar("submission_ns", default=None)

    @property
    def last_submission_ns(self) -> int | None:
        """当前调用上下文的单调时钟交付时间。无真实传输时为空，不代表设备起播。"""
        return self._submission_ns.get()

    @contextmanager
    def cancel_scope(self, is_cancelled: Callable[[], bool]) -> Iterator[None]:
        """绑定编排代次检查。内层不得屏蔽外层取消，退出时恢复原上下文。"""
        outer = self._cancel_fn.get()
        invalid = False

        def check() -> bool:
            nonlocal invalid
            if not invalid:
                try:
                    invalid = (outer is not None and outer()) or is_cancelled() is not False
                except Exception:
                    # 无法确认控制权时拒绝新请求，不能回退重播。
                    invalid = True
            return invalid

        token = self._cancel_fn.set(check)
        try:
            yield
        finally:
            self._cancel_fn.reset(token)

    def _cancelled(self) -> bool:
        check = self._cancel_fn.get()
        return check is not None and check()


class RpcHandoff:
    """每次播放独占一个可撤销入口，停止只替换入口，不等待网络回执。"""

    def __init__(
        self, authorize: Callable[[], bool], cancelled: Callable[[], bool] | None = None,
    ) -> None:
        self._authorize = authorize
        self._cancelled = cancelled
        self.submitted_ns: int | None = None
        self.send: Callable[[], Any] = _cancelled

    def receive(self) -> Any:
        # 一次性素材授权与任务许可分开，后者在交接时仍可撤销。
        if self._cancelled is not None and self._cancelled():
            return _CANCELLED
        self.submitted_ns = time.monotonic_ns()
        reply = _invoke(self)
        if reply is _CANCELLED:
            self.submitted_ns = None
        return reply

    def __call__(self) -> bool:
        return self._authorize()

    def revoke(self) -> None:
        """尚未交付的调用改为取消，已进入接收方的调用继续按设备回执结算。"""
        self.send = _cancelled

    def dispatch(self, send: Callable[[], Any]) -> Any:
        # 绑定前或绑定中发生的停止由代次检查拦截。核验通过后禁止重新绑定。
        self.send = send
        if not self._authorize():
            return _CANCELLED
        return _deliver(self)


def _dispatch(commit: Callable[[], bool] | None, send: Callable[[], Any]) -> Any:
    """让三类同步传输共用交接路径，兼容无守卫的查询和旧布尔回调。"""
    if isinstance(commit, RpcHandoff):
        return commit.dispatch(send)
    if commit is not None and not commit():
        return _CANCELLED
    return send()


class AimDKRpcClient:
    """远征 A3 Ultra AimDK V3.3 同步 HTTP JSON 客户端。"""

    def __init__(
        self,
        timeout_sec: float = 1.5,
        transport: RpcTransport | None = None,
        httpx_client: Any | None = None,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
    ) -> None:
        """初始化同步 RPC 客户端。

        Args:
            timeout_sec: 默认单次请求超时时间（秒），建议保持在 1.0~2.0s 以保障同步时延。
            transport: 可选自定义传输函数，便于单元测试零网络依赖注入。
            httpx_client: 可选的外部 httpx.Client 实例（不强制要求环境安装 httpx）。
            max_response_bytes: 单次 HTTP 响应体读取字节上限（默认 1 MiB）。
        """
        if timeout_sec <= 0:
            raise ValueError("timeout_sec 必须大于 0")
        if max_response_bytes <= 0:
            raise ValueError("max_response_bytes 必须大于 0")
        self._timeout_sec = float(timeout_sec)
        self._transport = transport
        self._httpx_client = httpx_client
        self._max_response_bytes = int(max_response_bytes)
        # 显式禁用系统代理与 3xx 自动重定向
        self._opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}),
            _NoRedirectHandler(),
        )

    @property
    def timeout_sec(self) -> float:
        return self._timeout_sec

    @property
    def uses_custom_transport(self) -> bool:
        """当前客户端是否注入了自定义传输层（单测桩等）。"""
        return self._transport is not None

    @property
    def poll_scope(self) -> object:
        """默认设备以 URL 区分，注入传输以其模拟设备实例区分。"""
        if self._transport is None:
            return AimDKRpcClient
        return getattr(self._transport, "__self__", self._transport)

    def post_guarded(
        self, url: str, payload: dict[str, Any], commit: Callable[[], bool],
    ) -> RpcResponse | None:
        """在传输入口提交。None 仅表示未提交，进入传输后保留真实回执。"""
        reply = self._request("POST", url, payload, commit=commit)
        return None if reply is _CANCELLED else reply

    def post_json(
        self,
        url: str,
        payload: dict[str, Any] | None = None,
        timeout_sec: float | None = None,
    ) -> RpcResponse:
        """发送 POST JSON RPC 请求并安全解析 JSON 响应。"""
        return self._request("POST", url, payload if payload is not None else {}, timeout_sec)

    def get_json(
        self,
        url: str,
        timeout_sec: float | None = None,
    ) -> RpcResponse:
        """发送 GET JSON 请求并安全解析 JSON 响应。"""
        return self._request("GET", url, None, timeout_sec)

    def check_tcp_reachable(
        self,
        host: str,
        port: int,
        timeout_sec: float | None = None,
    ) -> bool:
        """轻量 TCP 端口连通性探测（不产生业务 RPC 负载）。"""
        timeout = self._timeout_sec if timeout_sec is None else float(timeout_sec)
        try:
            with socket.create_connection((host, int(port)), timeout=timeout):
                return True
        except OSError:
            return False

    def _request(
        self,
        method: str,
        url: str,
        payload: dict[str, Any] | None,
        timeout_sec: float | None = None,
        commit: Callable[[], bool] | None = None,
    ) -> RpcResponse:
        timeout = self._timeout_sec if timeout_sec is None else float(timeout_sec)

        if self._transport is not None:
            try:
                reply = _dispatch(commit, partial(self._transport, method, url, payload, timeout))
                if (
                    not isinstance(reply, RpcResponse) or type(reply.ok) is not bool
                    or not isinstance(reply.data, dict)
                ):
                    return RpcResponse(False, 0, error="无有效传输回执")
                # 注入传输也必须满足 HTTP 成功条件，不能把矛盾回执当成明确拒绝后重发。
                if reply.ok and (
                    type(reply.status_code) is not int or not 200 <= reply.status_code < 300
                    or reply.error
                ):
                    return RpcResponse(False, 0, error="传输成功标志与状态码或错误信息冲突")
                return reply
            except Exception as exc:  # noqa: BLE001
                logger.warning("自定义 RPC 传输层异常 (%s %s): %s", method, url, exc)
                return RpcResponse(ok=False, status_code=0, error=str(exc))

        if self._httpx_client is not None:
            return self._request_via_httpx(method, url, payload, timeout, commit)

        return self._request_via_urllib(method, url, payload, timeout, commit)

    def _request_via_httpx(
        self,
        method: str,
        url: str,
        payload: dict[str, Any] | None,
        timeout: float,
        commit: Callable[[], bool] | None = None,
    ) -> RpcResponse:
        try:
            kwargs: dict[str, Any] = {
                "headers": {"Content-Type": "application/json"},
                "timeout": timeout,
                "follow_redirects": False,
            }
            if payload is not None:
                kwargs["json"] = payload
            resp = _dispatch(commit, partial(self._httpx_client.request, method, url, **kwargs))
            if resp is _CANCELLED:
                return _CANCELLED
            status_code = int(resp.status_code)
            raw_bytes = getattr(resp, "content", None)
            if isinstance(raw_bytes, (bytes, bytearray)):
                if len(raw_bytes) > self._max_response_bytes:
                    return RpcResponse(
                        ok=False,
                        status_code=status_code,
                        error=f"响应体超过 {self._max_response_bytes} 字节上限",
                    )
                raw_text = bytes(raw_bytes).decode("utf-8", errors="replace")
            else:
                raw_text = str(getattr(resp, "text", "") or "")
                if len(raw_text.encode("utf-8")) > self._max_response_bytes:
                    return RpcResponse(
                        ok=False,
                        status_code=status_code,
                        error=f"响应体超过 {self._max_response_bytes} 字节上限",
                    )
            return self._parse_http_result(status_code, raw_text, url)
        except Exception as exc:  # noqa: BLE001
            logger.warning("httpx RPC 请求失败 (%s %s): %s", method, url, exc)
            return RpcResponse(ok=False, status_code=0, error=str(exc))

    def _request_via_urllib(
        self,
        method: str,
        url: str,
        payload: dict[str, Any] | None,
        timeout: float,
        commit: Callable[[], bool] | None = None,
    ) -> RpcResponse:
        body: bytes | None = None
        headers = {"Accept": "application/json"}
        try:
            if payload is not None:
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                headers["Content-Type"] = "application/json"
            req = urllib.request.Request(url=url, data=body, headers=headers, method=method)
        except (ValueError, TypeError) as exc:
            logger.warning("构造 HTTP RPC 请求失败 (%s %s): %s", method, url, exc)
            return RpcResponse(ok=False, status_code=0, error=str(exc))

        try:
            opened = _dispatch(commit, partial(self._opener.open, req, timeout=timeout))
            if opened is _CANCELLED:
                return _CANCELLED
            with opened as resp:
                status_code = int(getattr(resp, "status", 200))
                expected_bytes = getattr(resp, "length", None)
                raw_bytes = resp.read(self._max_response_bytes + 1)
                if len(raw_bytes) > self._max_response_bytes:
                    logger.warning("HTTP RPC 响应体超限 (%s %s)", method, url)
                    return RpcResponse(
                        ok=False,
                        status_code=status_code,
                        error=f"响应体超过 {self._max_response_bytes} 字节上限",
                    )
                # 有界 read() 在服务端提前断开时可能只返回部分数据。
                if expected_bytes is not None and len(raw_bytes) < expected_bytes:
                    raise http.client.IncompleteRead(raw_bytes, expected_bytes - len(raw_bytes))
                raw_text = raw_bytes.decode("utf-8", errors="replace")
                return self._parse_http_result(status_code, raw_text, url)
        except urllib.error.HTTPError as exc:
            raw_text = ""
            try:
                raw_bytes = exc.read(self._max_response_bytes)
                raw_text = raw_bytes.decode("utf-8", errors="replace")
            except Exception:  # noqa: BLE001
                pass
            logger.warning("HTTP RPC 返回非 2xx (%s %s -> %s)", method, url, exc.code)
            parsed = self._safe_json_loads(raw_text)
            return RpcResponse(
                ok=False,
                status_code=int(exc.code),
                data=parsed or {},
                error=f"HTTP {exc.code}: {exc.reason}",
            )
        except (
            urllib.error.URLError,
            http.client.HTTPException,
            TimeoutError,
            OSError,
            ValueError,
        ) as exc:
            logger.warning("HTTP RPC 网络/协议异常 (%s %s): %s", method, url, exc)
            return RpcResponse(ok=False, status_code=0, error=str(exc))

    def _parse_http_result(self, status_code: int, raw_text: str, url: str) -> RpcResponse:
        is_2xx = 200 <= status_code < 300
        stripped = raw_text.strip()
        if not stripped:
            return RpcResponse(ok=is_2xx, status_code=status_code, data={})

        parsed = self._safe_json_loads(stripped)
        if parsed is None:
            logger.warning("HTTP RPC 响应非有效 JSON 对象 (%s): %s", url, stripped[:160])
            return RpcResponse(
                ok=False,
                status_code=status_code,
                data={},
                error=f"非 JSON 对象响应 (HTTP {status_code})",
            )
        return RpcResponse(
            ok=is_2xx,
            status_code=status_code,
            data=parsed,
            error="" if is_2xx else f"HTTP {status_code}",
        )

    @staticmethod
    def _safe_json_loads(raw_text: str) -> dict[str, Any] | None:
        if not raw_text.strip():
            return {}
        try:
            value = json.loads(raw_text)
        except json.JSONDecodeError:
            return None
        return value if isinstance(value, dict) else None
