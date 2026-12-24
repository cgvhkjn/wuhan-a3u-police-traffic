"""HDU 本地离线语音。主控跨机部署时使用 hdu_speech 中的客户端。

音频根目录默认 /agibot/data/var/interaction/audio，需预先部署并允许写入 queue/。
A1 仅使用本站明确登记的文档录音。B2 在 clips/ 下按原文存放「请」「号办理人前往」、
大写字母、数字、票号分隔符、完整窗口名称和完整方向提示的 WAV，各片段自带所需停顿。
可用 clips 映射指定其他文件名。B1 可注入接收整句、返回裸 16 kHz 单声道 PCM16 的函数。
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import struct
import tempfile
import threading
import uuid
import wave
from collections.abc import Callable, Iterable, Mapping
from copy import copy
from pathlib import Path

from contracts.models import ApprovedActionUnit, HallQueryResult, QueueCallRecord, SiteConfig

logger = logging.getLogger(__name__)
HDU_AUDIO_ROOT = Path("/agibot/data/var/interaction/audio")
_QUEUE_NAME = re.compile(r"call_[0-9a-f]{32}\.wav")
_MAX_PCM = 16000 * 2 * 60
_AUDIO_ERRORS = (
    OSError, ValueError, EOFError, wave.Error, RuntimeError, struct.error, OverflowError,
)


def valid_media_name(name: str) -> bool:
    """HDU 只接受根目录内的相对音频名，拒绝跨平台路径别名。"""
    return (
        isinstance(name, str)
        and 0 < len(name) <= 512
        and name.lower().endswith((".wav", ".pcm"))
        and not re.search(r'[\\:\x00-\x1f]', name)
        and all(part and part == part.strip(" .") for part in name.split("/"))
    )


def _pcm(data: bytes, wav: bool) -> bytes:
    """严格核对标准 PCM16 文件头和完整采样区。"""
    if wav:
        size = len(data) - 44
        header = struct.pack(
            "<4sI4s4sIHHIIHH4sI", b"RIFF", size + 36, b"WAVE", b"fmt ", 16,
            1, 1, 16000, 32000, 2, 16, b"data", size,
        )
        if data[:44] != header:
            raise ValueError("音频头与实际数据不符")
        data = data[44:]
    elif data.startswith((b"RIFF", b"OggS", b"ID3", b"fLaC")):
        raise ValueError("裸采样不能带容器头")
    if not data or len(data) % 2:
        raise ValueError("采样不完整")
    return data


def format_queue_speech(ticket: str, label: str, hint: str) -> str:
    """B1 逐字符读票号，保留窗口编号原文，只有方向提示非空时才加逗号。"""
    text = f"请 {' '.join(ticket)} 号办理人前往 {label.strip()}"
    direction = hint.strip()
    if direction:
        text += f"，{direction}"
    return text if text.endswith(("。", "！", "？")) else text + "。"


# 与 configs/approved_actions.yaml 模板同步。正式换包时两端显式注入相同的审核表。
_DEFAULT_ACTION_AUDIO = {
    "traffic_stop_publicity": "traffic_red_publicity.pcm",
    "traffic_go_publicity": "traffic_green_publicity.pcm",
    "helmet_reminder": "helmet_reminder.pcm",
}


_MOTION_ROOT = "/agibot/data/resources/default/motion/"
_DEFAULT_MOTIONS = {
    _MOTION_ROOT + "stop_gesture.mcap": "traffic_stop_publicity",
    _MOTION_ROOT + "go_gesture.mcap": "traffic_go_publicity",
    _MOTION_ROOT + "remind_gesture.mcap": "helmet_reminder",
}


def approved_action_maps(
    approved: Mapping[str, ApprovedActionUnit],
) -> tuple[dict[str, ApprovedActionUnit], dict[str, str]]:
    """装配时冻结动作路径、动作编号和离线录音的一对一关系。"""
    if not isinstance(approved, Mapping) or not approved:
        raise ValueError("显式审核表不能为空")
    motions: dict[str, ApprovedActionUnit] = {}
    audio: dict[str, str] = {}
    for key, unit in approved.items():
        if not isinstance(unit, ApprovedActionUnit) or not isinstance(key, str):
            raise ValueError("审核表必须按动作编号提供 ApprovedActionUnit")
        if not key or key != key.strip() or key != unit.action_id:
            raise ValueError("审核动作编号不匹配")
        reviewer = (unit.approved_by or "").strip().upper()
        markers = ("待确认", "待审核", "未审核", "TBD", "TODO", "PLACEHOLDER")
        if not reviewer or any(token in reviewer for token in markers):
            raise ValueError("动作缺少有效审核人")
        path = unit.motion_id
        if (
            not isinstance(path, str) or not path.startswith("/agibot/data/resources/")
            or not path.endswith(".mcap") or re.search(r'[\\:\x00-\x1f]', path)
            or any(not part or part != part.strip(" .") for part in path.split("/")[1:])
            or path in motions
        ):
            raise ValueError("动作路径非法或重复")
        name = unit.offline_audio_file
        if not valid_media_name(name):
            raise ValueError("动作音频路径无效")
        if _DEFAULT_MOTIONS.get(path, key) != key or any(
            name.casefold() == file.casefold() and key != action
            for action, file in _DEFAULT_ACTION_AUDIO.items()
        ):
            raise ValueError("不得将模板素材改作其他动作")
        if type(unit.duration_ms) is not int or not 0 < unit.duration_ms <= 60000:
            raise ValueError("审核动作时长无效")
        motions[path] = unit.model_copy(deep=True)
        audio[key] = name
    return motions, audio


class HallAudioManifest:
    """本站素材授权表。区分宣传、提醒、问答、转人工和本次叫号。"""

    def __init__(
        self, docs: Mapping[str, str], fallback: str, site_id: str = "",
        action_audio: Mapping[str, str] | None = None,
    ) -> None:
        self.site_id = site_id
        self._explicit_actions = action_audio is not None
        self._motions: dict[str, ApprovedActionUnit] | None = None
        self._motion_unknown = False
        actions = _DEFAULT_ACTION_AUDIO if action_audio is None else action_audio
        self.actions = dict(actions)
        for key, name in self.actions.items():
            if (
                not key or key.startswith(("queue_", "hall_qa"))
                or not valid_media_name(name)
                or name.casefold().startswith(("hall/", "queue/", "clips/"))
            ):
                raise ValueError("宣传或提醒素材配置无效")
        shared = {name.casefold() for name in self.actions.values()}
        if len(shared) != len(self.actions):
            raise ValueError("动作素材用途重复")

        def hall_name(name: str) -> bool:
            return (
                valid_media_name(name) and name.casefold() not in shared
                and not name.casefold().startswith(("queue/", "clips/"))
            )

        self.fallback = fallback if hall_name(fallback) else ""
        self.docs = {
            doc: name for doc, name in docs.items()
            if doc and hall_name(name) and name.casefold() != self.fallback.casefold()
        }
        self.names = frozenset(self.docs.values())
        self._calls: dict[str, tuple[str, str]] = {}
        self._call_lock = threading.Lock()
        self._local = threading.local()
        self._generation = object()

    @classmethod
    def from_site(
        cls, cfg: SiteConfig, action_audio: Mapping[str, str] | None = None,
    ) -> HallAudioManifest:
        """按窗口表排除已知的跨站窗口导览，同时保留正式库的显式文件映射。"""
        if not cfg.site_id or cfg.site_id.strip() != cfg.site_id:
            raise ValueError("离线音频清单缺少有效站点编号")
        windows = {w.window_id for w in cfg.windows}
        docs = {}
        for doc, name in cfg.hall_doc_audio_map.items():
            # 测试库导览可能以文档号或文件名出现，任一指向缺席窗口都不能播放。
            identifiers = (doc, Path(name).stem)
            guides = [re.fullmatch(r"KB_GUIDE_(W[0-9]+)", key) for key in identifiers]
            if any(match and match[1] not in windows for match in guides):
                continue
            docs[doc] = name
        fallback = cfg.hall_fallback_audio_file or "hall/hall_fallback_human.wav"
        return cls(docs, fallback, cfg.site_id, action_audio)

    def bind_actions(self, requested: Mapping[str, str] | None) -> Mapping[str, str] | None:
        """独立配置过的 HDU 不能被主控审核表静默覆盖。"""
        if self._explicit_actions:
            if requested is not None and requested != self.actions:
                raise ValueError("主控和 HDU 的审核动作录音映射不一致")
            return self.actions
        return requested

    def permits(self, name: str) -> bool:
        """核对问答文件或统一转人工提示是否属于本站清单。"""
        return bool(name) and (name in self.names or name == self.fallback)

    def document_ids(self, name: str) -> list[str]:
        """同一文件允许复用，跨机核对时按确定顺序比较全部关联文档。"""
        return sorted(doc for doc, path in self.docs.items() if path == name)

    def purpose(self, name: str) -> str:
        """从授权记录确定用途，磁盘上的遗留文件不能自行取得播放权限。"""
        if not valid_media_name(name):
            return ""
        if name == self.fallback:
            return "fallback"
        if name in self.names:
            return "answer"
        for action, path in self.actions.items():
            if name == path:
                return f"action:{action}"
        return "queue" if self.call_id(name) else ""

    def call_id(self, name: str) -> str:
        """只认可本次制备登记的文件，磁盘留存和文件名格式均不代表授权。"""
        with self._call_lock:
            for request_id, path in self._calls.values():
                if name and path == name:
                    return request_id
        return ""

    def begin_call(self, ticket: str, request_id: str) -> None:
        """撤销同票旧轮次并限制待处理记录数量。"""
        with self._call_lock:
            self._calls.pop(ticket, None)
            if len(self._calls) >= 256:
                self._calls.pop(next(iter(self._calls)))
            self._calls[ticket] = (request_id, "")

    def is_pending(self, ticket: str, request_id: str) -> bool:
        """在滚动清理前拦截已过期的制备请求，防止旧轮次挤掉新文件。"""
        with self._call_lock:
            return self._calls.get(ticket) == (request_id, "")

    def finish_call(self, ticket: str, request_id: str, name: str) -> str:
        """迟到的制备结果不能覆盖后来发起的同票请求。"""
        with self._call_lock:
            if not name or self._calls.get(ticket) != (request_id, ""):
                return ""
            self._calls[ticket] = (request_id, name)
            return name

    def invalidate(self) -> None:
        """停音撤销本次装配各线程尚未使用的播放资格。"""
        self._generation = object()

    @property
    def generation(self) -> object:
        """返回当前装配的授权代次，用于跨慢调用复核。"""
        return self._generation

    def record_preflight(self, name: str) -> None:
        """仅记录预检结果，不能凭文件名直接播放。"""
        self._local.checked = (self._generation, name)

    def revoke(self, name: str) -> None:
        """旧文件的核验失败不得撤销新一轮的有效授权。"""
        grant = getattr(self._local, "grant", None)
        if grant and grant[1] == name:
            self._local.grant = None

    def bind_motions(self, motions: dict[str, ApprovedActionUnit]) -> None:
        """仅在工厂为本次装配创建的独立视图上绑定审核快照。"""
        self._motions = motions

    def matches_action(self, unit: ApprovedActionUnit) -> bool:
        """给编排层在完整单元拆成端口参数之前校验，未绑定审核表时拒绝。"""
        return (
            self._motions is not None and isinstance(unit, ApprovedActionUnit)
            and type(unit.duration_ms) is int and self._motions.get(unit.motion_id) == unit
        )

    def _motion_action(self, motion: str) -> str:
        if self._motions is None:
            return _DEFAULT_MOTIONS.get(motion, "")
        unit = self._motions.get(motion)
        if not unit or self.actions.get(unit.action_id) != unit.offline_audio_file:
            return ""
        return unit.action_id

    def allows_timing(self, motion: str, duration_ms: int, auto_reset: bool) -> bool:
        if self._motions is None:
            return True
        unit = self._motions.get(motion)
        return (
            unit is not None and type(duration_ms) is int
            and duration_ms == unit.duration_ms and auto_reset is True
        )

    def set_motion_unknown(self, unknown: bool) -> None:
        """锁定和核清都作废旧预检，其他线程也不能沿用旧播放授权。"""
        self._motion_unknown = unknown
        self.invalidate()

    def admit_motion(self, motion: str, offline: bool) -> bool:
        """只消费预检。动作端口判明回执之前，不签发关联播放授权。"""
        generation, checked = getattr(self._local, "checked", (None, ""))
        self._local.checked = (None, "")
        if generation is not self._generation:
            checked = ""
        self._local.grant = None
        action = self._motion_action(motion)
        if not action or self._motion_unknown:
            return False
        name = self.actions.get(action, "")
        if any(name == path and action != key for key, path in _DEFAULT_ACTION_AUDIO.items()):
            return False
        if (offline or checked) and (not name or name != checked):
            return False
        return bool(name and self.purpose(name) == f"action:{action}")

    def grant_motion(self, motion: str, generation: object) -> None:
        """绑定预检时的代次，停音期间返回的迟到回执不能获得新代次授权。"""
        action = self._motion_action(motion)
        name = self.actions.get(action, "")
        if action and name and not self._motion_unknown:
            self._local.grant = (generation, name, f"action:{action}")

    def grant(self, name: str, purpose: str) -> str:
        """同步调用链仅保留一次核验结果。追踪号本身不能签发授权。"""
        valid = name and self.purpose(name) == purpose
        if purpose.startswith("action:") and self._motion_unknown:
            valid = False
        self._local.grant = (self._generation, name, purpose) if valid else None
        return name if self._local.grant else ""

    def authorize_play(self, name: str, trace: str) -> bool:
        """消费同一同步调用链的授权。历史格式的追踪号仅作冲突检查。"""
        purpose = self.purpose(name)
        if self._motion_unknown and purpose.startswith("action:"):
            return False
        expected_grant = (self._generation, name, purpose)
        if not purpose or getattr(self._local, "grant", None) != expected_grant:
            return False
        if purpose == "queue":
            with self._call_lock:
                for ticket, (_, path) in tuple(self._calls.items()):
                    if path != name:
                        continue
                    if "_" in trace and trace.rpartition("_")[0] != f"queue_{ticket}":
                        return False
                    del self._calls[ticket]
                    break
                else:
                    return False
        elif "_" in trace:
            prefix = trace.rpartition("_")[0]
            expected = purpose[7:] if purpose.startswith("action:") else "hall_qa"
            if prefix != expected:
                return False
        self._local.grant = None
        return True

    @staticmethod
    def answer_source(result: HallQueryResult) -> str:
        """只接受候选中的明确来源。旧契约仅在单候选时兼容。"""
        ids = result.matched_doc_ids
        selected = getattr(result, "selected_doc_id", "")
        if selected not in ("", None):
            return selected if isinstance(selected, str) and selected in ids else ""
        return ids[0] if len(ids) == 1 else ""

    def select(self, result: HallQueryResult) -> str:
        """转人工只用本站兜底，正常问答核对来源和显式录音。"""
        if result.needs_human_review:
            return self.fallback
        expected = self.docs.get(self.answer_source(result), "")
        explicit = result.offline_audio_file.strip()
        return expected if not explicit or explicit == expected else ""


def check_hall_inventory(
    cfg: SiteConfig, doc_ids: Iterable[str], media_ready: Callable[[str], bool]
) -> dict[str, list[str]]:
    """交付前对比本站审核库编号、配置映射与 HDU 文件，分项列出差异，不猜测编号别名。

    doc_ids 由审核库负责人按本站提供，media_ready 使用已装配的音频端口。
    文件可读取仅证明技术条件，录音内容和版本需另外试听签收。
    """
    manifest = HallAudioManifest.from_site(cfg)
    expected = set(doc_ids)
    configured = set(cfg.hall_doc_audio_map)
    invalid = configured - manifest.docs.keys()
    missing = []
    for doc in sorted(expected & manifest.docs.keys()):
        name = manifest.docs[doc]
        if media_ready(name) is not True:
            missing.append(f"{doc} -> {name}")
    return {
        "unmapped": sorted(expected - configured),
        "unknown_docs": sorted(configured - expected),
        "invalid_mappings": sorted(invalid),
        "unavailable": missing,
        "fallback_unavailable": (
            [] if manifest.fallback and media_ready(manifest.fallback) is True
            else [cfg.hall_fallback_audio_file or manifest.fallback]
        ),
    }


class OfflineSpeechAdapter:
    """HDU 上的 A1 问答解析与 B2 单文件制备，不负责发起播放。"""

    def __init__(
        self,
        root: str | Path = HDU_AUDIO_ROOT,
        *,
        doc_audio: Mapping[str, str] | None = None,
        fallback: str = "hall/hall_fallback_human.wav",
        clips: Mapping[str, str] | None = None,
        synthesize: Callable[[str], bytes] | None = None,
        keep: int = 50,
        reviewed_sha256: Mapping[str, str] | None = None,
        inventory_version: str = "",
        expected_version: str = "",
        inventory_site: str = "",
        simulation_only: bool = False,
        action_audio: Mapping[str, str] | None = None,
    ) -> None:
        if type(keep) is not int or keep < 1:
            raise ValueError("至少保留一条叫号音频")
        self.root = Path(root).resolve()
        self.hall = HallAudioManifest(doc_audio or {}, fallback, action_audio=action_audio)
        self._has_inventory = doc_audio is not None
        self.windows: dict[str, tuple[str, str]] | None = None
        self._clips = dict(clips or {})
        self._synthesize = synthesize
        self._keep = keep
        self._digests = dict(reviewed_sha256 or {})
        self._approved = bool(
            self._digests and expected_version.strip()
            and inventory_version == expected_version and inventory_site.strip()
        )
        self._inventory_site = inventory_site
        self.simulation_only = simulation_only is True and reviewed_sha256 is None
        self._generated: dict[str, str] = {}
        self._lock = threading.Lock()

    @classmethod
    def from_manifest_file(
        cls, path: str | Path, *, site_config: SiteConfig, expected_version: str,
        manifest_sha256: str, root: str | Path = HDU_AUDIO_ROOT,
    ) -> OfflineSpeechAdapter:
        """从 JSON 绑定本站资产。版本和整份清单的审核摘要由调用端独立提供。"""
        def unique_fields(pairs: list[tuple[str, object]]) -> dict[str, object]:
            fields = {}
            for key, value in pairs:
                if key in fields:
                    raise ValueError("审核清单含重复字段")
                fields[key] = value
            return fields

        with Path(path).open("rb") as stream:
            data = stream.read(1024 * 1024 + 1)
        if len(data) > 1024 * 1024 or hashlib.sha256(data).hexdigest() != manifest_sha256:
            raise ValueError("清单过大或与外部审核摘要不符")
        spec = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
        required = {"inventory_site", "inventory_version", "reviewed_sha256"}
        if not isinstance(spec, dict) or set(spec) != required:
            raise ValueError("审核清单字段不完整或含未知字段")
        if spec["inventory_site"] != site_config.site_id:
            raise ValueError("清单站点不匹配")
        if not expected_version.strip() or spec["inventory_version"] != expected_version:
            raise ValueError("清单版本不匹配")
        files = spec["reviewed_sha256"]
        if not isinstance(files, dict) or not files:
            raise ValueError("缺少已审核素材")
        seen = set()
        for name, digest in files.items():
            if (
                not valid_media_name(name) or name.casefold().startswith("queue/")
                or name.casefold() in seen or not isinstance(digest, str)
                or not re.fullmatch("[0-9a-f]{64}", digest)
            ):
                raise ValueError("清单素材路径或摘要无效")
            seen.add(name.casefold())
        bound = cls(root, expected_version=expected_version, **spec).for_site(site_config)
        if not all(bound._file_ready(name) for name in files):
            raise ValueError("清单素材缺失、格式错误或内容与审核摘要不符")
        return bound

    def for_site(
        self, cfg: SiteConfig, *, action_audio: Mapping[str, str] | None = None,
    ) -> OfflineSpeechAdapter:
        """按站点生成独立视图，不改写仍在使用的旧站配置和共享写锁。"""
        actions = self.hall.bind_actions(action_audio)
        manifest = HallAudioManifest.from_site(cfg, actions)
        if self.hall.site_id and self.hall.site_id != cfg.site_id:
            raise ValueError("HDU 资产与主控站点不一致")
        if self._has_inventory:
            # HDU 另有素材索引时两端必须同时认可文档与文件的对应关系。
            docs = {
                doc: name for doc, name in manifest.docs.items()
                if self.hall.docs.get(doc) == name
                and self.hall.document_ids(name) == manifest.document_ids(name)
            }
            fallback = manifest.fallback if manifest.fallback == self.hall.fallback else ""
            manifest = HallAudioManifest(docs, fallback, cfg.site_id, actions)
        bound = copy(self)
        bound.hall = manifest
        bound.windows = {w.window_id: (w.label, w.direction_hint) for w in cfg.windows}
        if len(bound.windows) != len(cfg.windows):
            raise ValueError("站点窗口编号重复")
        bound._has_inventory = True
        return bound

    def _path(self, name: str) -> Path:
        if not valid_media_name(name):
            raise ValueError("非法音频文件名")
        path = self.root / name
        if path.resolve() != path or not path.is_file():
            raise ValueError("文件缺失或含重定向路径")
        return path

    def media_ready(self, name: str) -> bool:
        """绑定后仅复查本次装配有权使用的素材。未绑定实例仅供本地制备和验盘。"""
        if not valid_media_name(name):
            return False
        if self.hall.site_id:
            if not self.hall.purpose(name):
                return False
        elif name.casefold().startswith("hall/") and not self.hall.permits(name):
            return False
        return self._file_ready(name)

    def _read_pcm(self, name: str) -> bytes:
        """静态资产只信任外部审核摘要。动态叫号与制备时的原始采样比较。"""
        path = self._path(name)
        with path.open("rb") as stream:
            size = os.fstat(stream.fileno()).st_size
            if not 0 < size <= 32 * 1024 * 1024:
                raise ValueError("音频长度无效")
            data = stream.read(size + 1)
            if len(data) != size:
                raise ValueError("音频读取不完整")
        pcm = _pcm(data, name.lower().endswith(".wav"))
        if name.startswith("queue/"):
            if hashlib.sha256(pcm).hexdigest() != self._generated.get(name):
                raise ValueError("叫号产物失效")
        elif not self.simulation_only:
            if not self._approved or self.hall.site_id != self._inventory_site:
                raise ValueError("缺少本站可信版本")
            if hashlib.sha256(data).hexdigest() != self._digests.get(name):
                raise ValueError("审核摘要缺失或不匹配")
        return pcm

    def _file_ready(self, name: str) -> bool:
        """校验文件结构与可信摘要，不授予播放权限。"""
        try:
            self._read_pcm(name)
            return True
        except _AUDIO_ERRORS:
            return False

    def resolve_hall_answer_audio(self, result: HallQueryResult) -> str:
        """仅返回本站已登记且当前仍可读取的问答素材。"""
        name = self.hall.select(result)
        purpose = "fallback" if result.needs_human_review else "answer"
        return self.hall.grant(name if self.media_ready(name) else "", purpose)

    def _clip(self, token: str) -> str:
        if not token or "/" in token or "\\" in token:
            raise ValueError("无效片段")
        name = self._clips.get(token, f"clips/{token}.wav")
        if self.hall.purpose(name) or name.casefold().startswith("queue/"):
            raise ValueError("词片不能复用业务录音")
        return name

    def _join(self, tokens: list[str]) -> bytes:
        pcm = bytearray()
        for token in tokens:
            chunk = self._read_pcm(self._clip(token))
            if len(pcm) + len(chunk) > _MAX_PCM:
                raise ValueError("叫号音频超过一分钟")
            pcm.extend(chunk)
        return bytes(pcm)

    def _queue_dir(self) -> Path:
        folder = self.root / "queue"
        if folder.resolve() != folder:
            raise ValueError("叫号目录不能是链接")
        folder.mkdir(exist_ok=True)
        return folder

    def health_check(self) -> bool:
        """检查目录和共用词干，具体票号和窗口素材在制备时逐一核验。"""
        if not self.simulation_only and (
            not self._approved or self._inventory_site != self.hall.site_id
        ):
            return False
        try:
            return os.access(self._queue_dir(), os.W_OK) and (
                self._synthesize is not None
                or all(self._file_ready(self._clip(t)) for t in ("请", "号办理人前往"))
            )
        except _AUDIO_ERRORS:
            return False

    def _publish(self, pcm: bytes, request_id: str) -> str:
        """同目录临时写入，校验后原子发布。只清理本服务命名的历史叫号。"""
        folder = self._queue_dir()
        name = f"queue/call_{request_id}.wav"
        final = self.root / name
        if final.exists():
            return ""
        with tempfile.NamedTemporaryFile(dir=folder, suffix=".wav", delete=False) as tmp:
            staging = Path(tmp.name)
        try:
            with wave.open(str(staging), "wb") as output:
                output.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
                output.writeframes(pcm)
            if _pcm(staging.read_bytes(), True) != pcm:
                raise ValueError("无法确认叫号音频落盘")
            # 清理失败时停止发布，避免每次失败仍多留一条无人使用的音频。
            self._prune(folder)
            staging.replace(final)
            self._generated[name] = hashlib.sha256(pcm).hexdigest()
            while len(self._generated) > self._keep:
                self._generated.pop(next(iter(self._generated)))
        finally:
            staging.unlink(missing_ok=True)
        return name if self._file_ready(name) else ""

    def _prune(self, folder: Path) -> None:
        history = [
            item for item in folder.iterdir()
            if _QUEUE_NAME.fullmatch(item.name)
            and not item.is_symlink() and item.is_file()
        ]
        history.sort(key=lambda item: item.stat().st_mtime_ns, reverse=True)
        for old in history[self._keep - 1:]:
            old.unlink(missing_ok=True)
            self._generated.pop(f"queue/{old.name}", None)

    def prepare_queue_call_audio(
        self,
        record: QueueCallRecord,
        window_label: str,
        direction_hint: str,
        speech_text: str,
    ) -> str:
        """每次仅生成一条完整音频。任何片段不可用时都不提供部分叫号。"""
        return self.prepare_call(
            record, window_label, direction_hint, speech_text, uuid.uuid4().hex,
        )

    def prepare_call(
        self, record: QueueCallRecord, window_label: str, direction_hint: str,
        speech_text: str, request_id: str,
    ) -> str:
        """本机和回环共用制备流程，文件名仅接受规范化的请求编号。"""
        if not isinstance(request_id, str) or not re.fullmatch("[0-9a-f]{32}", request_id):
            return ""
        if not self.simulation_only and (
            not self._approved or self._inventory_site != self.hall.site_id
        ):
            return ""
        if self.hall.site_id:
            self.hall.begin_call(record.ticket_no, request_id)
        if self.windows is not None:
            if self.windows.get(record.window_id) != (window_label, direction_hint):
                return ""
        ticket = record.ticket_no
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,16}", ticket) or not window_label.strip():
            return ""
        if sum(c.isdigit() for c in ticket) >= 11:
            return ""
        try:
            if self._synthesize is not None:
                if not speech_text.strip():
                    return ""
                # 本地编排传入原始模板，HDU 已规整的文本及自定义话术保持原样。
                if speech_text == f"请 {ticket} 号办理人前往 {window_label}，{direction_hint}。":
                    speech_text = format_queue_speech(ticket, window_label, direction_hint)
                pcm = self._synthesize(speech_text)
            else:
                tokens = ["请", *ticket.upper(), "号办理人前往", window_label]
                if direction_hint.strip():
                    tokens.append(direction_hint)
                pcm = self._join(tokens)
            if not isinstance(pcm, bytes) or not 0 < len(pcm) <= _MAX_PCM or len(pcm) % 2:
                return ""
            with self._lock:
                if self.hall.site_id and not self.hall.is_pending(ticket, request_id):
                    return ""
                name = self._publish(pcm, request_id)
                if self.hall.site_id:
                    current = self.hall.finish_call(ticket, request_id, name)
                    return self.hall.grant(current, "queue")
                return name
        except Exception as exc:
            # 外接 B1 后端也可能抛出异常，不记录票号、文本或路径。
            logger.warning("离线叫号制备失败 (%s)", type(exc).__name__)
            return ""
