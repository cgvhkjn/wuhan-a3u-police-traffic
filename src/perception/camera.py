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
    - health_check() 先做一次非阻塞 spin 尝试收帧，并区分启动宽限期与收帧后断流，
      避免默认 auto_step_on_poll=True 下编排层因首帧前健康检查恒 False 而永久不 poll；
    - 记录最近收帧时间，断流超过阈值时 health_check() 返回 False 触发编排层降级。
    """

    _context_lock = threading.Lock()
    _spin_lock = threading.Lock()
    _context_users: dict[int, tuple[object, int, bool]] = {}

    def __init__(
        self,
        topic: str = DEFAULT_CAMERA_TOPIC,
        node_name: str = "perception_vision",
        qos_depth: int = 10,
        stream_timeout_sec: float = 2.5,
        startup_grace_sec: float = 3.0,
    ) -> None:
        self.topic = topic
        self.node_name = node_name
        self.qos_depth = qos_depth
        self.stream_timeout_sec = stream_timeout_sec
        self.startup_grace_sec = startup_grace_sec
        self._node = None
        self._subscription = None
        self._rclpy = None
        self._owns_context = False
        self._context_registered = False
        self._latest: Frame | None = None
        self._last_rx_monotonic: float | None = None
        self._stream_generation = 0
        self._ready_since_monotonic: float | None = None
        self._lock = threading.Lock()
        self._operation_lock = threading.RLock()

    def _ensure_node(self) -> None:
        if self._node is not None:
            return
        import rclpy
        from rclpy.qos import QoSProfile, QoSHistoryPolicy, QoSReliabilityPolicy
        from sensor_msgs.msg import Image

        # 同进程可能与 src/adapters/ 共享 rclpy 上下文：先判 ok() 再 init。
        with self._context_lock:
            if self._node is not None and self._subscription is not None:
                return

            owns_context = False
            node = None
            subscription = None
            try:
                if not rclpy.ok():
                    rclpy.init(args=None)
                    owns_context = True
                node = rclpy.create_node(self.node_name)
                qos = QoSProfile(
                    history=QoSHistoryPolicy.KEEP_LAST,
                    depth=self.qos_depth,
                    reliability=QoSReliabilityPolicy.BEST_EFFORT,
                )
                subscription = node.create_subscription(
                    Image, self.topic, self._on_image, qos
                )
            except Exception:
                try:
                    if subscription is not None:
                        subscription.destroy()
                except Exception:
                    pass
                try:
                    if node is not None:
                        node.destroy_node()
                except Exception:
                    pass
                try:
                    if owns_context and rclpy.ok():
                        rclpy.shutdown()
                except Exception:
                    pass
                raise

            self._rclpy = rclpy
            self._owns_context = owns_context
            self._node = node
            self._subscription = subscription
            context_key = id(rclpy)
            entry = self._context_users.get(context_key)
            if entry is None:
                self._context_users[context_key] = (rclpy, 1, owns_context)
            else:
                self._context_users[context_key] = (rclpy, entry[1] + 1, entry[2])
            self._context_registered = True
        # 记录订阅建立时刻，作为启动宽限期起点（仅首次）。
        with self._lock:
            if self._ready_since_monotonic is None:
                self._ready_since_monotonic = time.monotonic()

    def _on_image(self, msg) -> None:
        stamp = getattr(getattr(msg, "header", None), "stamp", None)
        if stamp is not None:
            ts_ms = int(stamp.sec * 1000 + stamp.nanosec / 1_000_000)
        else:
            ts_ms = int(time.time() * 1000)
        with self._lock:
            now = time.monotonic()
            if (
                self._last_rx_monotonic is not None
                and now - self._last_rx_monotonic > self.stream_timeout_sec
            ):
                self._stream_generation += 1
            self._latest = Frame(
                timestamp_ms=ts_ms,
                image=msg,
                source=self.topic,
                stream_generation=self._stream_generation,
            )
            self._last_rx_monotonic = now

    def next_frame(self) -> Frame | None:
        """驱动一次回调并返回自上次调用以来的新帧；无新帧返回 None。"""

        with self._operation_lock:
            self._ensure_node()
            # ROS 2 默认执行器由多个帧源共享，串行调用 spin_once。
            with self._spin_lock:
                self._rclpy.spin_once(self._node, timeout_sec=0.0)
            with self._lock:
                frame = self._latest
                self._latest = None  # 消费后清空，避免重复返回已处理帧。
                return frame

    def health_check(self) -> bool:
        """非阻塞健康检查：驱动一次回调后再判断，避免默认自动步进下的启动死锁。

        auto_step_on_poll=True 时编排层先判 health_check() 为真才 poll_events()，
        而 spin_once 只在 next_frame() 里调用——若首帧前 health_check 恒 False，
        就永远不会 poll、永远收不到首帧。这里做一次 timeout_sec=0 的 spin 尝试收帧，
        并区分「启动宽限期」（订阅刚建立、尚无帧，允许通过）与「收帧后断流超时」。
        """

        with self._operation_lock:
            try:
                self._ensure_node()
            except Exception:
                return False
            if self._node is None or self._subscription is None:
                return False
            # 无副作用地驱动回调，可能填充 _latest，但不会消费帧。
            try:
                with self._spin_lock:
                    self._rclpy.spin_once(self._node, timeout_sec=0.0)
            except Exception:
                return False
            now = time.monotonic()
            with self._lock:
                last_rx = self._last_rx_monotonic
                ready_since = self._ready_since_monotonic
            if last_rx is None:
                if ready_since is None:
                    return False
                return (now - ready_since) <= self.startup_grace_sec
            return (now - last_rx) <= self.stream_timeout_sec

    def close(self) -> None:
        """释放订阅与节点；仅销毁自己创建的 rclpy 上下文。"""

        # 等待本实例读帧/健康检查结束，并等待共享 executor 的当前 spin 结束。
        with self._operation_lock, self._spin_lock:
            self._close_locked()

    def _close_locked(self) -> None:
        """调用方持有实例操作锁和共享 spin 锁时释放本实例资源。"""

        with self._lock:
            subscription, node = self._subscription, self._node
            rclpy = self._rclpy
            registered = self._context_registered
            self._subscription = None
            self._node = None
            self._latest = None
            if self._last_rx_monotonic is not None:
                self._stream_generation += 1
            self._last_rx_monotonic = None
            self._ready_since_monotonic = None
            self._context_registered = False
        try:
            if subscription is not None:
                subscription.destroy()
        except Exception:
            pass
        try:
            if node is not None and rclpy is not None:
                node.destroy_node()
        except Exception:
            pass
        if registered and rclpy is not None:
            with self._context_lock:
                context_key = id(rclpy)
                entry = self._context_users.get(context_key)
                if entry is not None:
                    if entry[1] == 1:
                        self._context_users.pop(context_key, None)
                        # 新实例的 ok/init/create 必须等旧上下文完全退出。
                        try:
                            if entry[2] and rclpy.ok():
                                rclpy.shutdown()
                        except Exception:
                            pass
                    else:
                        self._context_users[context_key] = (
                            rclpy,
                            entry[1] - 1,
                            entry[2],
                        )
        self._rclpy = None
        self._owns_context = False
