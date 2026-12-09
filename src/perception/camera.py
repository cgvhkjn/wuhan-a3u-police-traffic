"""相机帧源抽象与 A3 Ultra AimDK V3.3 ROS 2 订阅实现。

真机部署约束（来自 docs/architecture/aimdk_v33_protocol_spec.md）：
- 视觉程序必须运行在 ADU（10.42.10.11，NVIDIA Thor），不得部署到 MDU；
- ROS_DOMAIN_ID=232、ROS_SUPER_CLIENT=TRUE、ROS_DISCOVERY_SERVER 必须与全队一致；
- QoS 必须 history=KEEP_LAST、depth=10、reliability=BEST_EFFORT；
- 禁止 apt 安装依赖，解码/推理依赖随包自带。
"""

from __future__ import annotations

import threading
import time
from typing import Iterable, Protocol

from .types import Frame

# 比赛建议主用头部双目左 RGB：2400x1800 @ 30FPS，中远距离头盔/灯色/逆行更稳。
CAMERA_TOPICS = {
    "head_stereo_left": "/hal/head_stereo_left_fisheye_camera/rgb",
    "head_stereo_right": "/hal/head_stereo_right_fisheye_camera/rgb",
    "head_left": "/hal/head_left_fisheye_camera/rgb",
    "head_right": "/hal/head_right_fisheye_camera/rgb",
    "head_rear": "/hal/head_rear_fisheye_camera/rgb",
    "chest_d457": "/hal/chest_front_d457_camera/rgb",
}
DEFAULT_CAMERA_TOPIC = CAMERA_TOPICS["head_stereo_left"]


class FrameSource(Protocol):
    def next_frame(self) -> Frame | None: ...
    def health_check(self) -> bool: ...
    def close(self) -> None: ...


class MockFrameSource:
    """本地模拟帧源：无真机时驱动全链路测试。"""

    def __init__(self, frames: Iterable[Frame] | None = None) -> None:
        self._frames = list(frames or [])
        self._index = 0
        self.healthy = True

    def append(self, frame: Frame) -> None:
        self._frames.append(frame)

    def next_frame(self) -> Frame | None:
        if self._index >= len(self._frames):
            return None
        frame = self._frames[self._index]
        self._index += 1
        return frame

    def health_check(self) -> bool:
        return self.healthy

    def close(self) -> None:
        return None


class ROS2TopicFrameSource:
    """ROS 2 图像订阅源。

    - rclpy 仅在实例化/使用时导入，避免无机器人环境报错；
    - rclpy.init() 先判 rclpy.ok()，避免与 src/adapters/ 同进程重复初始化抛 RuntimeError；
    - next_frame() 消费后清空引用，不重复返回旧帧；
    - 记录最近收帧时间，断流超过阈值时 health_check() 返回 False 触发编排层降级。
    """

    def __init__(
        self,
        topic: str = DEFAULT_CAMERA_TOPIC,
        node_name: str = "perception_vision",
        qos_depth: int = 10,
        stream_timeout_sec: float = 2.5,
    ) -> None:
        self.topic = topic
        self.node_name = node_name
        self.qos_depth = qos_depth
        self.stream_timeout_sec = stream_timeout_sec
        self._node = None
        self._subscription = None
        self._rclpy = None
        self._owns_context = False
        self._latest: Frame | None = None
        self._last_rx_monotonic: float | None = None
        self._lock = threading.Lock()

    def _ensure_node(self) -> None:
        if self._node is not None:
            return
        import rclpy
        from rclpy.qos import QoSProfile, QoSHistoryPolicy, QoSReliabilityPolicy
        from sensor_msgs.msg import Image

        self._rclpy = rclpy
        # 同进程可能与 src/adapters/ 共享 rclpy 上下文：先判 ok() 再 init。
        if not rclpy.ok():
            rclpy.init(args=None)
            self._owns_context = True
        self._node = rclpy.create_node(self.node_name)
        qos = QoSProfile(
            history=QoSHistoryPolicy.KEEP_LAST,
            depth=self.qos_depth,
            reliability=QoSReliabilityPolicy.BEST_EFFORT,
        )
        self._subscription = self._node.create_subscription(
            Image, self.topic, self._on_image, qos
        )

    def _on_image(self, msg) -> None:
        stamp = getattr(getattr(msg, "header", None), "stamp", None)
        if stamp is not None:
            ts_ms = int(stamp.sec * 1000 + stamp.nanosec / 1_000_000)
        else:
            ts_ms = int(time.time() * 1000)
        with self._lock:
            self._latest = Frame(timestamp_ms=ts_ms, image=msg, source=self.topic)
            self._last_rx_monotonic = time.monotonic()

    def next_frame(self) -> Frame | None:
        """驱动一次回调并返回自上次调用以来的新帧；无新帧返回 None。"""

        self._ensure_node()
        # 关键修复：spin_once 是模块级函数，不是 node 的方法。
        self._rclpy.spin_once(self._node, timeout_sec=0.0)
        with self._lock:
            frame = self._latest
            self._latest = None  # 消费后清空，避免重复返回已处理帧。
            return frame

    def health_check(self) -> bool:
        try:
            self._ensure_node()
        except Exception:
            return False
        if self._node is None or self._subscription is None:
            return False
        with self._lock:
            last_rx = self._last_rx_monotonic
        if last_rx is None:
            # 尚未收到任何帧：节点可用但无数据，按降级处理。
            return False
        return (time.monotonic() - last_rx) <= self.stream_timeout_sec

    def close(self) -> None:
        """释放订阅与节点；仅销毁自己创建的 rclpy 上下文。"""

        with self._lock:
            subscription, node = self._subscription, self._node
            rclpy, owns_context = self._rclpy, self._owns_context
            self._subscription = None
            self._node = None
            self._latest = None
            self._last_rx_monotonic = None
        try:
            if node is not None and rclpy is not None:
                node.destroy_node()
        except Exception:
            pass
        try:
            if owns_context and rclpy is not None and rclpy.ok():
                rclpy.shutdown()
        except Exception:
            pass
        self._rclpy = None
        self._owns_context = False
