"""尹文卓负责的视觉感知与离线配时研判模块（Issue #4）。

对外只暴露 PerceptionService，它同时满足：
- contracts.ports.PerceptionPort
- contracts.ports.TrafficTimingAdvisorPort

严禁修改 src/contracts/；严禁输出人脸、姓名、车牌等身份信息。
"""

from .anonymity import AnonymityViolation, assert_anonymous_event, make_anonymous_track_id
from .calibration import LaneConfig, SceneConfig, ZoneConfig, load_scene_config
from .camera import (
    CAMERA_TOPICS,
    DEFAULT_CAMERA_TOPIC,
    FrameSource,
    MockFrameSource,
    ROS2TopicFrameSource,
)
from .detection import ALLOWED_LABELS, IDENTITY_LABELS, DetectorPort, MockDetector
from .events import (
    EventJudger,
    helmet_covers_rider,
    is_no_helmet_subject,
    lamp_phase_from_detections,
)
from .flow import FlowAggregator
from .pipeline import PerceptionService
from .timing import OfflineTimingAdvisor
from .tracking import SimpleTracker
from .types import Detection, Frame, TrackState

__all__ = [
    "AnonymityViolation",
    "ALLOWED_LABELS",
    "CAMERA_TOPICS",
    "DEFAULT_CAMERA_TOPIC",
    "Detection",
    "DetectorPort",
    "EventJudger",
    "FlowAggregator",
    "helmet_covers_rider",
    "is_no_helmet_subject",
    "Frame",
    "FrameSource",
    "IDENTITY_LABELS",
    "LaneConfig",
    "MockDetector",
    "MockFrameSource",
    "OfflineTimingAdvisor",
    "PerceptionService",
    "ROS2TopicFrameSource",
    "SceneConfig",
    "SimpleTracker",
    "TrackState",
    "ZoneConfig",
    "assert_anonymous_event",
    "lamp_phase_from_detections",
    "load_scene_config",
    "make_anonymous_track_id",
]
