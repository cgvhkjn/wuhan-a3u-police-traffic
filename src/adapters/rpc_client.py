"""AimDK V3.3 同步 HTTP JSON RPC 通信底座与轮询限流工具。

设计要点：
1. 默认仅依赖 Python 标准库（urllib.request），确保在未安装 httpx 的最小 CI 环境中 100% 可用；
2. 禁用系统 HTTP 代理直连机器人内网（10.42.10.x），规避工控机系统代理导致的连接超时；
3. 支持通过 transport 回调或可选外部客户端注入，方便离线单元测试与长连接复用；
4. 所有方法均为同步调用，并严格控制超时时间，避免拖累动作/语音同步 P95 时延。
"""

from __future__ import annotations

import json
import logging
import socket
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any, Callable

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class RpcResponse:
    """统一的 HTTP JSON RPC 响应封装。"""

    ok: bool
    status_code: int
    data: dict[str, Any] = field(default_factory=dict)
    error: str = ""


RpcTransport = Callable[[str, str, dict[str, Any] | None, float], RpcResponse]


class MinIntervalGate:
    """基于单调时钟的最小调用间隔门控（用于兜底守卫 AimDK 轮询频控红线）。"""

    def __init__(
        self,
        min_interval_sec: float,
        monotonic_fn: Callable[[], float] | None = None,
    ) -> None:
        self._min_interval_sec = max(0.0, float(min_interval_sec))
        self._monotonic = monotonic_fn or time.monotonic
        self._last_ts: float | None = None
        self._lock = threading.Lock()

    @property
    def min_interval_sec(self) -> float:
        return self._min_interval_sec

    def try_acquire(self) -> bool:
        """若已达到最小间隔则更新时间戳并返回 True，否则返回 False。"""
        with self._lock:
            now = self._monotonic()
            if self._last_ts is not None and (now - self._last_ts) < self._min_interval_sec:
                return False
            self._last_ts = now
            return True

    def reset(self) -> None:
        """重置门控记录（仅用于测试或显式状态复位）。"""
        with self._lock:
            self._last_ts = None


class AimDKRpcClient:
    """远征 A3 Ultra AimDK V3.3 同步 HTTP JSON 客户端。"""

    def __init__(
        self,
        timeout_sec: float = 1.5,
        transport: RpcTransport | None = None,
        httpx_client: Any | None = None,
    ) -> None:
        """初始化同步 RPC 客户端。

        Args:
            timeout_sec: 默认单次请求超时时间（秒），建议保持在 1.0~2.0s 以保障同步时延。
            transport: 可选自定义传输函数，便于单元测试零网络依赖注入。
            httpx_client: 可选的外部 httpx.Client 实例（不强制要求环境安装 httpx）。
        """
        if timeout_sec <= 0:
            raise ValueError("timeout_sec 必须大于 0")
        self._timeout_sec = float(timeout_sec)
        self._transport = transport
        self._httpx_client = httpx_client
        # 显式禁用系统代理，防止机载局域网 10.42.10.x 请求被本机代理劫持
        self._opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    @property
    def timeout_sec(self) -> float:
        return self._timeout_sec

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
        timeout_sec: float | None,
    ) -> RpcResponse:
        timeout = self._timeout_sec if timeout_sec is None else float(timeout_sec)

        if self._transport is not None:
            try:
                return self._transport(method, url, payload, timeout)
            except Exception as exc:  # noqa: BLE001
                logger.warning("自定义 RPC 传输层异常 (%s %s): %s", method, url, exc)
                return RpcResponse(ok=False, status_code=0, error=str(exc))

        if self._httpx_client is not None:
            return self._request_via_httpx(method, url, payload, timeout)

        return self._request_via_urllib(method, url, payload, timeout)

    def _request_via_httpx(
        self,
        method: str,
        url: str,
        payload: dict[str, Any] | None,
        timeout: float,
    ) -> RpcResponse:
        try:
            kwargs: dict[str, Any] = {
                "headers": {"Content-Type": "application/json"},
                "timeout": timeout,
            }
            if payload is not None:
                kwargs["json"] = payload
            resp = self._httpx_client.request(method, url, **kwargs)
            status_code = int(resp.status_code)
            raw_text = resp.text or ""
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
    ) -> RpcResponse:
        body: bytes | None = None
        headers = {"Accept": "application/json"}
        if payload is not None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url=url, data=body, headers=headers, method=method)
        try:
            with self._opener.open(req, timeout=timeout) as resp:
                status_code = int(getattr(resp, "status", 200))
                raw_text = resp.read().decode("utf-8", errors="replace")
                return self._parse_http_result(status_code, raw_text, url)
        except urllib.error.HTTPError as exc:
            raw_text = ""
            try:
                raw_text = exc.read().decode("utf-8", errors="replace")
            except Exception:  # noqa: BLE001
                pass
            logger.warning("HTTP RPC 返回非 2xx (%s %s -> %s)", method, url, exc.code)
            parsed = self._safe_json_loads(raw_text)
            return RpcResponse(
                ok=False,
                status_code=int(exc.code),
                data=parsed,
                error=f"HTTP {exc.code}: {exc.reason}",
            )
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            logger.warning("HTTP RPC 网络异常 (%s %s): %s", method, url, exc)
            return RpcResponse(ok=False, status_code=0, error=str(exc))

    def _parse_http_result(self, status_code: int, raw_text: str, url: str) -> RpcResponse:
        is_2xx = 200 <= status_code < 300
        if not raw_text.strip():
            return RpcResponse(ok=is_2xx, status_code=status_code, data={})

        parsed = self._safe_json_loads(raw_text)
        if not parsed and raw_text.strip() not in ("{}", "null"):
            logger.warning("HTTP RPC 响应非有效 JSON 对象 (%s): %s", url, raw_text[:160])
            return RpcResponse(
                ok=is_2xx,
                status_code=status_code,
                data={},
                error="" if is_2xx else f"非 JSON 响应 (HTTP {status_code})",
            )
        return RpcResponse(
            ok=is_2xx,
            status_code=status_code,
            data=parsed,
            error="" if is_2xx else f"HTTP {status_code}",
        )

    @staticmethod
    def _safe_json_loads(raw_text: str) -> dict[str, Any]:
        if not raw_text.strip():
            return {}
        try:
            value = json.loads(raw_text)
        except json.JSONDecodeError:
            return {}
        return value if isinstance(value, dict) else {}
