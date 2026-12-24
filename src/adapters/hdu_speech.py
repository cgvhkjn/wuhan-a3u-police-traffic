"""隔离局域网内的 HDU 语音制备服务与主控代理，不传音频数据，不调用播放 RPC。

HDU 进程显式调用 create_hdu_server(assets, (hdu_ip, port), windows, controller_ip)
并在上下文内运行 serve_forever()。主控侧创建 HduSpeechClient(hdu_ip, port)，
作为 offline_speech_port 传入 build_adapters_from_site_config。监听端口需双方约定。
所有服务启动时传入 assets.for_site(cfg) 并使用 cfg.windows。主控工厂自动绑定本站清单。
仅用于受控内网，来源地址限制不提供身份认证或加密。
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterable, Mapping
from copy import copy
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

    def __init__(
        self, hdu_ip: str, port: int, *, client: AimDKRpcClient | None = None,
        action_audio: Mapping[str, str] | None = None,
    ) -> None:
        if not 0 < port <= 65535:
            raise ValueError("无效的 HDU 语音服务端口")
        self.hall = HallAudioManifest({}, "", action_audio=action_audio)
        self._host = _host(hdu_ip)
        self._base = f"http://{self._host}:{port}"
        self._client = client or AimDKRpcClient(timeout_sec=1.0)

    def for_site(
        self, cfg: SiteConfig, *, action_audio: Mapping[str, str] | None = None,
    ) -> HduSpeechClient:
        """独立绑定本站音频索引，允许同一主控重新装配不同站点。"""
        bound = copy(self)
        bound.hall = HallAudioManifest.from_site(cfg, self.hall.bind_actions(action_audio))
        return bound

    @property
    def hdu_ip(self) -> str:
        """供装配层核对资产服务与播放服务是否指向同一台 HDU。"""
        return self._host

    def _post(self, route: str, **data: Any) -> dict[str, Any]:
        site = self.hall.site_id
        if not site:
            return {}
        data.setdefault("request_id", uuid.uuid4().hex)
        envelope = {k: data[k] for k in ("purpose", "request_id")}
        envelope["site_id"] = site
        response = self._client.post_json(self._base + route, {**data, **envelope})
        if not response.ok or not isinstance(response.data, dict):
            return {}
        if any(response.data.get(k) != v for k, v in envelope.items()):
            return {}
        return response.data

    def media_ready(self, name: str) -> bool:
        """两端按各自清单独立判定用途，并核对文件、用途和完整文档集合。"""
        purpose = self.hall.purpose(name)
        if not purpose:
            return False
        docs = self.hall.document_ids(name)
        request_id = self.hall.call_id(name) if purpose == "queue" else uuid.uuid4().hex
        if purpose == "queue" and not request_id:
            return False
        reply = self._post(
            "/ready", name=name, purpose=purpose, docs=docs, request_id=request_id,
        )
        return (
            reply.get("ready") is True and reply.get("name") == name
            and reply.get("purpose") == purpose and reply.get("docs") == docs
            and reply.get("request_id", "") == request_id
        )

    def health_check(self) -> bool:
        """由实际制备节点检查音频目录与共用素材。"""
        return self._post("/health", purpose="health").get("ready") is True

    def resolve_hall_answer_audio(self, result: HallQueryResult) -> str:
        """只提交解析所需字段，不跨机传送问答内容。"""
        self.hall.grant("", "")
        expected = self.hall.select(result)
        if not expected or not self.hall.site_id:
            return ""
        docs = self.hall.document_ids(expected)
        source = "" if result.needs_human_review else self.hall.answer_source(result)
        data = self._post(
            "/hall", purpose=self.hall.purpose(expected), docs=docs, selected_doc_id=source,
            matched_doc_ids=result.matched_doc_ids,
            needs_human_review=result.needs_human_review,
            offline_audio_file=result.offline_audio_file,
        )
        if (
            data.get("name") != expected or data.get("docs") != docs
            or data.get("selected_doc_id") != source
        ):
            return ""
        return self.hall.grant(expected, self.hall.purpose(expected))

    def prepare_queue_call_audio(
        self,
        record: QueueCallRecord,
        window_label: str,
        direction_hint: str,
        speech_text: str,
    ) -> str:
        """发送结构化票据和窗口信息，由 HDU 使用本地窗口配置复核。"""
        request_id = uuid.uuid4().hex
        self.hall.begin_call(record.ticket_no, request_id)
        data = self._post(
            "/queue", purpose="queue", ticket=record.ticket_no, window=record.window_id,
            label=window_label, hint=direction_hint, request_id=request_id,
        )
        name = data.get("name")
        if (
            data.get("request_id") != request_id or not isinstance(name, str)
            or name != f"queue/call_{request_id}.wav"
            or data.get("ticket") != record.ticket_no or data.get("window") != record.window_id
        ):
            return ""
        current = self.hall.finish_call(record.ticket_no, request_id, name)
        return self.hall.grant(current, "queue")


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
    site = assets.hall.site_id
    if not site or assets.windows is None:
        raise ValueError("HDU 语音服务必须先绑定站点")
    actual = {win.window_id: (win.label, win.direction_hint) for win in entries}
    if actual != assets.windows:
        raise ValueError("HDU 窗口表与资产站点不一致")

    if assets.simulation_only and not IPv4Address(address[0]).is_loopback:
        raise ValueError("未审核的模拟素材仅可用于本机回环")
    recent: dict[str, None] = {}

    def dispatch(route: str, data: dict[str, Any]) -> dict[str, Any]:
        request_id = data.get("request_id")
        if (
            data.get("site_id") != site or not isinstance(request_id, str)
            or not re.fullmatch("[0-9a-f]{32}", request_id)
        ):
            return {"ready": False, "name": ""}
        if route == "/health":
            if data.get("purpose") != "health":
                return {"ready": False}
            return {"ready": assets.health_check(), "purpose": "health"}
        if route == "/ready":
            name = data["name"]
            purpose = assets.hall.purpose(name)
            if not purpose or data.get("purpose") != purpose:
                return {"ready": False}
            if purpose == "queue" and assets.hall.call_id(name) != request_id:
                return {"ready": False}
            docs = assets.hall.document_ids(name)
            if data.get("docs") != docs:
                return {"ready": False}
            return {
                "ready": assets.media_ready(name), "name": name, "purpose": purpose,
                "docs": docs, "request_id": request_id,
            }
        if route == "/hall":
            human = data["needs_human_review"]
            selected = data.get("selected_doc_id")
            purpose = "fallback" if human else "answer"
            if data.get("purpose") != purpose or (not human and not selected):
                return {"name": ""}
            if type(human) is not bool or not isinstance(selected, str):
                return {"name": ""}
            result = HallQueryResult(
                answer_text="", confidence=0, needs_human_review=human,
                matched_doc_ids=data["matched_doc_ids"],
                offline_audio_file=data.get("offline_audio_file", ""),
            )
            if selected:
                if human or selected not in result.matched_doc_ids:
                    return {"name": ""}
                result.matched_doc_ids = [selected]
            name = assets.resolve_hall_answer_audio(result)
            docs = assets.hall.document_ids(name)
            if not name or data.get("docs") != docs:
                return {"name": ""}
            source = "" if human else assets.hall.answer_source(result)
            return {"name": name, "docs": docs, "selected_doc_id": source, "purpose": purpose}
        if route == "/queue":
            if data.get("purpose") != "queue" or request_id in recent:
                return {"name": ""}
            recent[request_id] = None
            if len(recent) > 4096:
                recent.pop(next(iter(recent)))
            win = approved[data["window"]]
            if (data["label"], data["hint"]) != (win.label, win.direction_hint):
                return {"name": ""}
            record = QueueCallRecord(
                ticket_no=data["ticket"], window_id=win.window_id,
                source=QueueSource.API, timestamp_ms=0,
            )
            text = format_queue_speech(record.ticket_no, win.label, win.direction_hint)
            name = assets.prepare_call(record, win.label, win.direction_hint, text, request_id)
            return {
                "name": name, "purpose": "queue", "ticket": record.ticket_no,
                "window": win.window_id,
            }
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
                result["site_id"] = site
                if "purpose" in result:
                    result["request_id"] = data["request_id"]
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
