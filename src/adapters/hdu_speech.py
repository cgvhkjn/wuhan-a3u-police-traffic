"""隔离局域网内的 HDU 语音制备服务与主控代理，不传音频数据，不调用播放 RPC。

HDU 进程显式调用 create_hdu_server(assets, (hdu_ip, port), windows, controller_ip)
并在上下文内运行 serve_forever()。主控侧创建 HduSpeechClient(hdu_ip, port)，
作为 offline_speech_port 传入 build_adapters_from_site_config。监听端口需双方约定。
问答服务启动时传入 assets.for_site(cfg) 并使用 cfg.windows。主控工厂自动绑定本站清单。
仅用于受控内网，来源地址限制不提供身份认证或加密。
"""

from __future__ import annotations

import json
from copy import copy
from collections.abc import Iterable
from http.server import BaseHTTPRequestHandler, HTTPServer
from ipaddress import IPv4Address, IPv4Network
from typing import Any

from contracts.models import HallQueryResult, QueueCallRecord, QueueSource, SiteConfig, WindowInfo

from .offline_speech import (
    HallAudioManifest,
    OfflineSpeechAdapter,
    format_queue_speech,
    valid_media_name,
)
from .rpc_client import AimDKRpcClient


_LAN = tuple(IPv4Network(net) for net in ('10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16'))


def _host(ip: str) -> str:
    addr = IPv4Address(ip)
    if not addr.is_loopback and not any(addr in network for network in _LAN):
        raise ValueError("离线语音只允许回环或私有局域网地址")
    return str(addr)


class HduSpeechClient:
    """主控侧离线资产代理。超时不重试，不将本机文件当作 HDU 文件。"""

    def __init__(self, hdu_ip: str, port: int, *, client: AimDKRpcClient | None = None):
        if not 0 < port <= 65535:
            raise ValueError("无效的 HDU 语音服务端口")
        self.hall = HallAudioManifest({}, "")
        self._host = _host(hdu_ip)
        self._base = f"http://{self._host}:{port}"
        self._client = client or AimDKRpcClient(timeout_sec=1.0)

    def for_site(self, cfg: SiteConfig) -> HduSpeechClient:
        """独立绑定本站音频索引，允许同一主控重新装配不同站点。"""
        bound = copy(self)
        bound.hall = HallAudioManifest.from_site(cfg)
        return bound

    @property
    def hdu_ip(self) -> str:
        """供装配层核对资产服务与播放服务是否指向同一台 HDU。"""
        return self._host

    def _post(self, route: str, **data: Any) -> dict[str, Any]:
        response = self._client.post_json(self._base + route, data)
        return response.data if response.ok else {}

    def media_ready(self, name: str) -> bool:
        """仅接受 HDU 对当前文件的明确肯定回执。"""
        if not valid_media_name(name):
            return False
        if name.casefold().startswith("hall/") or self.hall.permits(name):
            if not self.hall.site_id or not self.hall.permits(name):
                return False
            reply = self._post(
                "/ready", name=name, site_id=self.hall.site_id, docs=self.hall.document_ids(name)
            )
            if reply.get("site_id") != self.hall.site_id:
                return False
        else:
            reply = self._post("/ready", name=name)
        return reply.get("ready") is True and reply.get("name") == name

    def health_check(self) -> bool:
        """由实际制备节点检查音频目录与共用素材。"""
        return self._post("/health").get("ready") is True

    def resolve_hall_answer_audio(self, result: HallQueryResult) -> str:
        """只提交解析所需字段，不跨机传送问答内容。"""
        expected = self.hall.select(result)
        if not expected or not self.hall.site_id:
            return ""
        data = self._post(
            "/hall",
            site_id=self.hall.site_id,
            matched_doc_ids=result.matched_doc_ids,
            needs_human_review=result.needs_human_review,
            offline_audio_file=result.offline_audio_file,
        )
        name = data.get("name")
        if data.get("site_id") != self.hall.site_id or name != expected:
            return ""
        return name

    def prepare_queue_call_audio(
        self,
        record: QueueCallRecord,
        window_label: str,
        direction_hint: str,
        speech_text: str,
    ) -> str:
        """发送结构化票据和窗口信息，由 HDU 使用本地窗口配置复核。"""
        data = self._post(
            "/queue", ticket=record.ticket_no, window=record.window_id,
            label=window_label, hint=direction_hint,
        )
        name = data.get("name")
        return name if valid_media_name(name) and name.startswith("queue/") else ""


def create_hdu_server(
    assets: OfflineSpeechAdapter,
    address: tuple[str, int],
    windows: Iterable[WindowInfo],
    controller_ip: str,
) -> HTTPServer:
    """仅绑定指定 HDU 地址并接受指定主控的短请求，单进程串行制备与清理。"""
    allowed = _host(controller_ip)
    entries = list(windows)
    approved = {win.window_id: win for win in entries}
    if len(approved) != len(entries):
        raise ValueError("HDU 窗口编号重复")
    if assets.windows is not None:
        actual = {win.window_id: (win.label, win.direction_hint) for win in entries}
        if actual != assets.windows:
            raise ValueError("HDU 窗口表与资产站点不一致")

    def dispatch(route: str, data: dict[str, Any]) -> dict[str, Any]:
        if route == "/health":
            return {"ready": assets.health_check()}
        if route == "/ready":
            name = data["name"]
            if not valid_media_name(name):
                return {"ready": False}
            hall_file = name.casefold().startswith("hall/") or assets.hall.permits(name)
            if "site_id" in data or hall_file:
                if not assets.hall.site_id or data.get("site_id") != assets.hall.site_id:
                    return {"ready": False}
                if not assets.hall.permits(name):
                    return {"ready": False}
                if data.get("docs") != assets.hall.document_ids(name):
                    return {"ready": False}
            return {
                "ready": assets.media_ready(name), "name": name, "site_id": assets.hall.site_id,
            }
        if route == "/hall":
            if not assets.hall.site_id or data.pop("site_id", None) != assets.hall.site_id:
                return {"name": ""}
            result = HallQueryResult(answer_text="", confidence=0, **data)
            return {
                "name": assets.resolve_hall_answer_audio(result), "site_id": assets.hall.site_id,
            }
        if route == "/queue":
            win = approved[data["window"]]
            if (data["label"], data["hint"]) != (win.label, win.direction_hint):
                return {"name": ""}
            record = QueueCallRecord(
                ticket_no=data["ticket"], window_id=win.window_id,
                source=QueueSource.API, timestamp_ms=0,
            )
            text = format_queue_speech(record.ticket_no, win.label, win.direction_hint)
            name = assets.prepare_queue_call_audio(record, win.label, win.direction_hint, text)
            return {"name": name}
        raise ValueError("未知请求")

    class Handler(BaseHTTPRequestHandler):
        """限制请求长度和读超时，不记录业务数据。"""

        timeout = 2.0

        def log_message(self, format: str, *args: Any) -> None:
            return

        def do_POST(self) -> None:
            """只处理小型 JSON 对象，拒绝来源不符或畸形的请求。"""
            if self.client_address[0] != allowed:
                self.send_error(403)
                return
            try:
                size = int(self.headers.get("Content-Length", "0"))
                if not 0 < size <= 8192:
                    raise ValueError
                data = json.loads(self.rfile.read(size))
                if not isinstance(data, dict):
                    raise ValueError
                result = dispatch(self.path, data)
            except (ValueError, TypeError, KeyError, RecursionError):
                self.send_error(400)
                return
            body = json.dumps(result).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return HTTPServer((_host(address[0]), address[1]), Handler)
