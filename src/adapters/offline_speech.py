"""HDU 本地离线语音。主控跨机部署时使用 hdu_speech 中的客户端。

音频根目录默认 /agibot/data/var/interaction/audio，需预先部署并允许写入 queue/。
A1 仅使用本站明确登记的文档录音。B2 在 clips/ 下按原文存放「请」「号办理人前往」、
大写字母、数字、票号分隔符、完整窗口名称和完整方向提示的 WAV，各片段自带所需停顿。
可用 clips 映射指定其他文件名。B1 可注入接收整句、返回裸 16 kHz 单声道 PCM16 的函数。
"""

from __future__ import annotations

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

from contracts.models import HallQueryResult, QueueCallRecord, SiteConfig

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


def _wav_size(reader: wave.Wave_read, size: int) -> int:
    """校验固定 44 字节头和实际数据长度，不能仅凭头部声明接受截断文件。"""
    n = reader.getnframes()
    if (
        reader.getparams()[:3] != (1, 2, 16000)
        or reader.getcomptype() != "NONE"
        or n <= 0
        or size != 44 + 2 * n
    ):
        raise ValueError("需要标准 16 kHz、16 bit、单声道 WAV")
    return n


def format_queue_speech(ticket: str, label: str, hint: str) -> str:
    """B1 逐字符读票号，保留窗口编号原文，只有方向提示非空时才加逗号。"""
    text = f"请 {' '.join(ticket)} 号办理人前往 {label.strip()}"
    direction = hint.strip()
    if direction:
        text += f"，{direction}"
    return text if text.endswith(("。", "！", "？")) else text + "。"


class HallAudioManifest:
    """本站问答录音清单。站点映射为空时不从旧文件名推断可播答案。"""

    def __init__(
        self, docs: Mapping[str, str], fallback: str, site_id: str = ""
    ) -> None:
        self.site_id = site_id
        self.fallback = fallback if valid_media_name(fallback) else ""
        self.docs = {
            doc: name for doc, name in docs.items()
            if doc and valid_media_name(name) and name != self.fallback
        }
        self.names = frozenset(self.docs.values())

    @classmethod
    def from_site(cls, cfg: SiteConfig) -> HallAudioManifest:
        """按窗口表排除已知的跨站窗口导览，同时保留正式库的显式文件映射。"""
        if not cfg.site_id.strip():
            raise ValueError("离线音频清单缺少站点编号")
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
        return cls(docs, fallback, cfg.site_id)

    def permits(self, name: str) -> bool:
        """核对问答文件或统一转人工提示是否属于本站清单。"""
        return bool(name) and (name in self.names or name == self.fallback)

    def document_ids(self, name: str) -> list[str]:
        """同一文件允许复用，跨机核对时按确定顺序比较全部关联文档。"""
        return sorted(doc for doc, path in self.docs.items() if path == name)

    def select(self, result: HallQueryResult) -> str:
        """拒绝歧义、未知编号以及与已登记文档不一致的显式文件。"""
        if result.needs_human_review:
            return self.fallback
        if len(result.matched_doc_ids) != 1:
            return ""
        expected = self.docs.get(result.matched_doc_ids[0], "")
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
    ) -> None:
        if type(keep) is not int or keep < 1:
            raise ValueError("至少保留一条叫号音频")
        self.root = Path(root).resolve()
        self.hall = HallAudioManifest(doc_audio or {}, fallback)
        self._has_inventory = doc_audio is not None
        self.windows: dict[str, tuple[str, str]] | None = None
        self._clips = dict(clips or {})
        self._synthesize = synthesize
        self._keep = keep
        self._lock = threading.Lock()

    def for_site(self, cfg: SiteConfig) -> OfflineSpeechAdapter:
        """按站点生成独立视图，不改写仍在使用的旧站配置和共享写锁。"""
        manifest = HallAudioManifest.from_site(cfg)
        if self.hall.site_id and self.hall.site_id != cfg.site_id:
            raise ValueError("HDU 资产与主控站点不一致")
        if self._has_inventory:
            # HDU 另有素材索引时两端必须同时认可文档与文件的对应关系。
            docs = {
                doc: name for doc, name in manifest.docs.items()
                if self.hall.docs.get(doc) == name
            }
            fallback = manifest.fallback if manifest.fallback == self.hall.fallback else ""
            manifest = HallAudioManifest(docs, fallback, cfg.site_id)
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
        """播放前重新检查本机文件，不缓存此前检查结果。"""
        if not valid_media_name(name):
            return False
        if name.casefold().startswith("hall/") and not self.hall.permits(name):
            return False
        try:
            path = self._path(name)
            with path.open("rb") as stream:
                size = os.fstat(stream.fileno()).st_size
                if path.suffix.lower() == ".pcm":
                    return size > 0 and size % 2 == 0
                with wave.open(stream, "rb") as reader:
                    n = _wav_size(reader, size)
                    reader.setpos(n - 1)
                    return len(reader.readframes(1)) == 2
        except _AUDIO_ERRORS:
            return False

    def resolve_hall_answer_audio(self, result: HallQueryResult) -> str:
        """仅返回本站已登记且当前仍可读取的问答素材。"""
        name = self.hall.select(result)
        return name if self.media_ready(name) else ""

    def _clip(self, token: str) -> str:
        if not token or "/" in token or "\\" in token:
            raise ValueError("无效片段")
        return self._clips.get(token, f"clips/{token}.wav")

    def _join(self, tokens: list[str]) -> bytes:
        pcm = bytearray()
        for token in tokens:
            path = self._path(self._clip(token))
            with path.open("rb") as stream, wave.open(stream, "rb") as reader:
                n = _wav_size(reader, os.fstat(stream.fileno()).st_size)
                if len(pcm) + n * 2 > _MAX_PCM:
                    raise ValueError("叫号音频超过一分钟")
                chunk = reader.readframes(n)
                if len(chunk) != n * 2:
                    raise ValueError("片段数据不完整")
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
        try:
            return os.access(self._queue_dir(), os.W_OK) and (
                self._synthesize is not None
                or all(self.media_ready(self._clip(t)) for t in ("请", "号办理人前往"))
            )
        except _AUDIO_ERRORS:
            return False

    def _publish(self, pcm: bytes) -> str:
        """同目录临时写入，校验后原子发布。只清理本服务命名的历史叫号。"""
        folder = self._queue_dir()
        name = f"queue/call_{uuid.uuid4().hex}.wav"
        final = self.root / name
        with tempfile.NamedTemporaryFile(dir=folder, suffix=".wav", delete=False) as tmp:
            staging = Path(tmp.name)
        try:
            with wave.open(str(staging), "wb") as output:
                output.setparams((1, 2, 16000, 0, "NONE", "not compressed"))
                output.writeframes(pcm)
            if not self.media_ready(f"queue/{staging.name}"):
                raise ValueError("无法确认叫号音频落盘")
            # 清理失败时停止发布，避免每次失败仍多留一条无人使用的音频。
            self._prune(folder)
            staging.replace(final)
        finally:
            staging.unlink(missing_ok=True)
        return name if self.media_ready(name) else ""

    def _prune(self, folder: Path) -> None:
        history = [
            item for item in folder.iterdir()
            if _QUEUE_NAME.fullmatch(item.name)
            and not item.is_symlink() and item.is_file()
        ]
        history.sort(key=lambda item: item.stat().st_mtime_ns, reverse=True)
        for old in history[self._keep - 1:]:
            old.unlink(missing_ok=True)

    def prepare_queue_call_audio(
        self,
        record: QueueCallRecord,
        window_label: str,
        direction_hint: str,
        speech_text: str,
    ) -> str:
        """每次仅生成一条完整音频。任何片段不可用时都不提供部分叫号。"""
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
                return self._publish(pcm)
        except Exception as exc:
            # 外接 B1 后端也可能抛出异常，不记录票号、文本或路径。
            logger.warning("离线叫号制备失败 (%s)", type(exc).__name__)
            return ""
