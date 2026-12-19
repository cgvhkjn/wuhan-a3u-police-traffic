"""轻量多目标跟踪（ByteTrack 思路的最小可控实现）。

设计目标：
- 只产生匿名 track_id（T + 十六进制），不得写入任何身份字段；
- 无 numpy / cv2 依赖，CI 与本地模拟帧可跑；
- 真机接入时可用 ByteTrack 适配器替换 ``TrackerPort``，判定层无需改动。
"""

from __future__ import annotations

import threading
import weakref
from typing import Iterable, Protocol

from .anonymity import make_anonymous_track_id
from .calibration import SceneConfig
from .types import Detection, TrackState, bbox_iou


class TrackerPort(Protocol):
    """外接实现须支持弱引用，每个实例只接收同一站点及标定的帧。"""

    def update(
        self, detections: Iterable[Detection], now_ms: int
    ) -> list[tuple[TrackState, Detection]]:
        """返回本帧完成关联的 (轨迹状态, 检测) 对。"""


_external_tracker_scenes: dict[int, tuple[weakref.ReferenceType[TrackerPort], SceneConfig]] = {}
_external_tracker_lock = threading.RLock()


def bind_external_tracker(tracker: TrackerPort, scene: SceneConfig) -> None:
    """按实例绑定标定，直到跟踪器本身释放。"""
    key = id(tracker)
    with _external_tracker_lock:
        binding = _external_tracker_scenes.get(key)
        if binding is not None and binding[0]() is tracker:
            if binding[1] != scene:
                raise ValueError("外接跟踪器已绑定其他站点或标定，请创建新的跟踪器实例")
            return

        def forget(reference: weakref.ReferenceType[TrackerPort]) -> None:
            with _external_tracker_lock:
                current = _external_tracker_scenes.get(key)
                if current is not None and current[0] is reference:
                    del _external_tracker_scenes[key]

        try:
            reference = weakref.ref(tracker, forget)
        except TypeError as exc:
            raise TypeError("外接跟踪器须支持弱引用，使用 __slots__ 时请包含 __weakref__") from exc
        _external_tracker_scenes[key] = (reference, scene)


class SimpleTracker:
    """基于 IoU 的贪心关联 + 超时淘汰。"""

    def __init__(
        self,
        iou_threshold: float = 0.3,
        max_age_ms: int = 2000,
        id_prefix: str = "T",
    ) -> None:
        self._iou_threshold = iou_threshold
        self._max_age_ms = max_age_ms
        self._prefix = id_prefix
        self._tracks: dict[str, TrackState] = {}
        self._counter = 0
        self._scene: SceneConfig | None = None
        self._scene_lock = threading.Lock()

    def update_for_scene(
        self, scene: SceneConfig, detections: Iterable[Detection], now_ms: int
    ) -> list[tuple[TrackState, Detection]]:
        """每帧核对标定，避免多个服务交替使用跟踪器时串用旧轨迹。"""

        with self._scene_lock:
            if self._scene != scene:
                # 同站点换线也须丢弃旧轨迹及其越线记忆，保留递增的匿名 ID。
                self._tracks.clear()
                self._scene = scene
            return self.update(detections, now_ms)

    @property
    def tracks(self) -> dict[str, TrackState]:
        return self._tracks

    def _new_track_id(self) -> str:
        self._counter += 1
        return make_anonymous_track_id(f"{self._prefix}{self._counter:04d}")

    def update(
        self, detections: Iterable[Detection], now_ms: int
    ) -> list[tuple[TrackState, Detection]]:
        dets = list(detections)
        stale = [
            tid
            for tid, state in self._tracks.items()
            if now_ms - state.last_seen_ms > self._max_age_ms
        ]
        for tid in stale:
            self._tracks.pop(tid, None)

        assigned: set[int] = set()
        pairs: list[tuple[TrackState, Detection]] = []
        # 第一轮：已有轨迹优先按 IoU 关联
        for state in list(self._tracks.values()):
            if not state.trajectory:
                continue
            last_bbox = state.last_bbox
            if last_bbox is None:
                continue
            best_idx, best_iou = -1, 0.0
            for idx, det in enumerate(dets):
                if idx in assigned or det.label != state.label:
                    continue
                score = bbox_iou(last_bbox, det.bbox)
                if score > best_iou:
                    best_idx, best_iou = idx, score
            if best_idx >= 0 and best_iou >= self._iou_threshold:
                det = dets[best_idx]
                assigned.add(best_idx)
                pairs.append(self._update_state(state, det, now_ms))
        # 第二轮：未关联检测创建新轨迹
        for idx, det in enumerate(dets):
            if idx in assigned:
                continue
            state = TrackState(
                track_id=self._new_track_id(),
                label=det.label,
                last_seen_ms=now_ms,
            )
            self._tracks[state.track_id] = state
            pairs.append(self._update_state(state, det, now_ms))
        return pairs

    def _update_state(
        self, state: TrackState, det: Detection, now_ms: int
    ) -> tuple[TrackState, Detection]:
        state.push(det.bbox, now_ms)
        # helmet_seen 由 events.py 按"头盔自身面积重叠率 + 上半部"归属判定后回写；
        # 头盔是独立检测类，不能在这里仅凭类别就置位（会造成戴头盔仍报警）。
        bound = Detection(
            label=det.label,
            bbox=det.bbox,
            confidence=det.confidence,
            track_id=state.track_id,
        )
        return state, bound
