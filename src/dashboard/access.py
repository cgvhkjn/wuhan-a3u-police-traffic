"""看板访问边界：本机访问，或 HTTPS 局域网上经认证的操作员。"""

from __future__ import annotations

import base64
import binascii
import re
import secrets
from ipaddress import ip_address

from starlette.requests import HTTPConnection
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

_STAFF_ID = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,31}")


def _is_loopback(host: str | None) -> bool:
    try:
        return bool(host and ip_address(host).is_loopback)
    except ValueError:
        return False


class OperatorAccess:
    def __init__(
        self, app: ASGIApp, credentials: tuple[str, str] | None = None
    ) -> None:
        self.app = app
        self.operator_id = None
        self.expected = None
        if credentials is not None:
            user, password = credentials
            if not _STAFF_ID.fullmatch(user) or not password:
                raise ValueError("看板权限需要字母开头的操作员代号和非空口令")
            self.operator_id = user
            self.expected = f"{user}:{password}".encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        conn = HTTPConnection(scope)
        failure = self._failure(conn)
        if failure:
            status, detail = failure
            if scope["type"] == "websocket":
                await send({"type": "websocket.close", "code": 1008})
            else:
                headers = {"WWW-Authenticate": 'Basic realm="Hall dashboard", charset="UTF-8"'}
                await JSONResponse(
                    {"detail": detail}, status_code=status, headers=headers if status == 401 else {}
                )(scope, receive, send)
            return
        if self.operator_id:
            conn.state.operator_id = self.operator_id

        async def send_private(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = [
                    (key, value) for key, value in message.get("headers", [])
                    if key.lower() != b"cache-control"
                ]
                message = {**message, "headers": [*headers, (b"cache-control", b"no-store")]}
            await send(message)

        await self.app(scope, receive, send_private)

    def _failure(self, conn: HTTPConnection) -> tuple[int, str] | None:
        scheme = conn.url.scheme
        tls = scheme in ("https", "wss")
        hostname = conn.url.hostname
        local_host = hostname == "localhost" or _is_loopback(hostname)
        local_client = bool(conn.client and _is_loopback(conn.client.host))
        if not (local_client and local_host):
            if self.expected is None:
                return 403, "未配置局域网看板认证，仅允许本机访问"
            if not tls:
                return 403, "局域网访问请使用 HTTPS"

        method = conn.scope.get("method", "")
        if method not in ("GET", "HEAD", "OPTIONS"):
            origin = conn.headers.get("origin")
            origin_scheme = "https" if tls else "http"
            actual_origin = f"{origin_scheme}://{conn.url.netloc}"
            if origin is not None and origin != actual_origin:
                return 403, "看板操作仅允许同源页面"

        if self.expected is not None:
            scheme_name, _, token = conn.headers.get("authorization", "").partition(" ")
            if scheme_name.lower() != "basic" or not self._valid(token):
                return 401, "请使用工作人员账号登录看板"
        return None

    def _valid(self, token: str) -> bool:
        try:
            supplied = base64.b64decode(token, validate=True)
        except (binascii.Error, ValueError):
            return False
        return self.expected is not None and secrets.compare_digest(supplied, self.expected)
