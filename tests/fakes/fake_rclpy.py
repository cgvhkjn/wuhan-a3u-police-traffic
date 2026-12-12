"""ROS 2 rclpy 最小桩件：无需真机即可验证 camera.py 的订阅与断流逻辑。

通过 sys.modules 注入，测试结束后由 fixture 恢复。
"""

from __future__ import annotations

import types
from collections import deque


class FakeSubscription:
    """模拟 rclpy 订阅：close() 时应被显式 destroy。"""

    def __init__(self, topic: str, callback) -> None:
        self.topic = topic
        self.callback = callback
        self.destroyed = False

    def destroy(self) -> None:
        self.destroyed = True


class FakeNode:
    def __init__(self, name: str) -> None:
        self.name = name
        self.subscriptions: list[tuple[object, str, object, object]] = []
        self.subscription_objects: list[FakeSubscription] = []
        self.destroyed = False

    def create_subscription(self, msg_type, topic, callback, qos):
        self.subscriptions.append((msg_type, topic, callback, qos))
        sub = FakeSubscription(topic, callback)
        self.subscription_objects.append(sub)
        return sub

    def destroy_node(self) -> None:
        self.destroyed = True


class FakeContext:
    def __init__(self) -> None:
        self.initialized = False
        self.spin_calls = 0
        self.nodes: list[FakeNode] = []
        self.pending: deque[object] = deque()


def build_fake_rclpy() -> tuple[types.ModuleType, FakeContext]:
    ctx = FakeContext()
    rclpy = types.ModuleType("rclpy")
    rclpy.ok = lambda: ctx.initialized
    rclpy.init = lambda args=None: setattr(ctx, "initialized", True)
    rclpy.shutdown = lambda: setattr(ctx, "initialized", False)
    rclpy.create_node = lambda name: _create_node(ctx, name)
    rclpy.spin_once = lambda node, timeout_sec=0.0: _spin_once(ctx)

    qos = types.ModuleType("rclpy.qos")

    class QoSHistoryPolicy:
        KEEP_LAST = "keep_last"

    class QoSReliabilityPolicy:
        BEST_EFFORT = "best_effort"

    class QoSProfile:
        def __init__(self, history, depth, reliability):
            self.history, self.depth, self.reliability = history, depth, reliability

    qos.QoSHistoryPolicy = QoSHistoryPolicy
    qos.QoSReliabilityPolicy = QoSReliabilityPolicy
    qos.QoSProfile = QoSProfile
    rclpy.qos = qos
    return rclpy, ctx


def build_fake_sensor_msgs() -> types.ModuleType:
    sensor_msgs = types.ModuleType("sensor_msgs")
    msg = types.ModuleType("sensor_msgs.msg")

    class Image:
        pass

    msg.Image = Image
    sensor_msgs.msg = msg
    return sensor_msgs


def _create_node(ctx: FakeContext, name: str) -> FakeNode:
    node = FakeNode(name)
    ctx.nodes.append(node)
    return node


def _spin_once(ctx: FakeContext) -> None:
    ctx.spin_calls += 1
    if not ctx.pending:
        return
    msg = ctx.pending.popleft()
    for node in ctx.nodes:
        for _, topic, callback, _ in node.subscriptions:
            callback(msg)
