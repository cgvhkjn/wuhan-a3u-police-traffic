# 视觉感知与离线配时研判模块（尹文卓 / Issue #4）

## 契约对齐

本模块**不修改** `src/contracts/`，只实现其中两个 Protocol：

| 契约 | 实现位置 | 关键方法 |
| :--- | :--- | :--- |
| `PerceptionPort` | `PerceptionService` | `poll_events()` / `get_flow_snapshot(intersection_id, period_label)` / `health_check()` |
| `TrafficTimingAdvisorPort` | `PerceptionService` 继承 `OfflineTimingAdvisor` | `recommend_plan(snapshot, plans)` |

编排器装配示例（队长在 `src/orchestrator/runtime.py` 中完成）：

```python
from perception import PerceptionService, SceneConfig, load_scene_config

scene = load_scene_config("configs/sites/jiangan_sim_01.yaml")  # 由简浩维护点位配置
vision = PerceptionService(scene=scene, source=..., detector=..., lamp_provider=...)

orchestrator = build_orchestrator_from_files(
    ..., perception_port=vision, timing_advisor_port=vision
)
```

两个 Port 可以注入同一个实例（`PerceptionService` 同时满足），也可以拆开注入。

离线回放时，给 `PerceptionService` 和单独装配的 `OfflineTimingAdvisor`
传入同一个 `clock_ms_fn`。回调返回与 `Frame.timestamp_ms` 同一时间基准的
整数毫秒值，默认使用系统时间。帧龄允许 0 至 60,000 ms（含边界）。
缺失、超期或时间戳超前的快照会使推荐结果降级为 `NO_VALID_DATA`。

**驱动模型**：编排层只通过 `poll_events()` 轮询，没有独立采集循环，因此
`PerceptionService(auto_step_on_poll=True)`（默认）会在每次 `poll_events()` 时自动
推进一帧相机采集。若外部已有独立采集循环，显式传 `auto_step_on_poll=False` 并
自行调用 `process_frame()`，避免重复推进。`_queue`、`flow` 由 `RLock` 保护，
事件队列用有界 `deque(maxlen=2048)`。停机或换站时调用原服务的
`close()`，释放帧源并清空原站待取事件。新站须使用绑定新标定的服务。

视觉事件与帧使用同源的整数毫秒时间戳。按跨组契约 V2.3，
进入队列及 `poll_events()` 取出前均校验 `timestamp_ms > 0`、
滞后 `≤ 10,000 ms`、超前 `≤ 1,000 ms`，编排消费前再次校验并负责审计。
感知健康检查或取帧、处理失败会清空此前的事件队列并作废在途旧结果，
成功处理新帧后才能重新积累事件。ROS 2 帧源按实际接收间隔识别断流，
即使健康检查先收到恢复帧，处理该帧前也会丢弃旧积压。
`process_frame()` 的返回值仍供离线检测评估，
业务消费者通过 `poll_events()` 获取已通过时效校验的事件。

## 标定、组件交接与帧顺序

- 服务、聚合器和判定器创建后绑定只读标定。站点来源统一去除首尾空白，缺失时保持为空。跨站或同站换标定须新建服务。
- 同一标定允许在构造或运行时交接组件。首次注入和本服务重复赋值保留实例。其他服务接收 `FlowAggregator` 时复制当时的计数、时间戳和占道解除进度，接收 `EventJudger` 时只继承去重窗口。两端后续写入独立，事件队列和去重记录留在原服务。
- 外接跟踪器在赋值时核验标定。构造时 `None` 选用默认组件，运行中将 `flow`、`judger` 或 `tracker` 设为 `None` 会抛出 `TypeError` 并保留原实例。
- 检测可以并行。比最新已处理帧时间戳更小的结果不更新轨迹、事件、聚合或健康状态。取帧抛错、未取到帧或时间戳类型不合法时，快照降级到时间戳 0，此前在途的检测结果也会失效。故障后接收的有效帧处理成功即可恢复。检测异常仍传给该帧调用方。

## 真机帧源

默认相机为 `/hal/head_stereo_left_fisheye_camera/rgb`（2400×1800 @ 30FPS）。
`ROS2TopicFrameSource` 延迟到首次 `next_frame()`/`health_check()` 才导入 `rclpy`，
无真机环境不会报错。关键实现点：`rclpy.init()` 前先判 `rclpy.ok()`（与
`src/adapters/` 同进程共享上下文不冲突）；用模块级 `rclpy.spin_once(node, timeout_sec=0.0)`
驱动回调；每帧消费后清空引用不重复返回；记录最近收帧时间，断流超过
`stream_timeout_sec`（默认 2.5s）时 `health_check()` 返回 False 触发编排层降级；
`close()` 只销毁自己创建的 rclpy 上下文。测试用 `tests/fakes/fake_rclpy.py` 注入桩件。

部署前必须满足（见 `docs/architecture/aimdk_v33_protocol_spec.md`）：
- 程序运行在 **ADU**（10.42.10.11），不得放到 MDU；
- `source /agibot/software/v0/entry/env/env.sh`（外部工控机则 `source /opt/ros/jazzy/setup.bash`）；
- `ROS_DOMAIN_ID=232`、`ROS_SUPER_CLIENT=TRUE`、
  `ROS_DISCOVERY_SERVER="10.42.10.10:11811;10.42.10.12:11811"`；
- QoS：`KEEP_LAST / depth=10 / BEST_EFFORT`；
- 禁止 `apt` 安装依赖，模型权重与解码库随包自带。

## 合规红线（代码层强制）

1. `detection.py` 白名单：身份类标签（face/plate/name/id_card）在检测源头丢弃。
2. `anonymity.py`：`track_id` 只能是 `T` + 4~16 位十六进制；疑似车牌/身份证直接抛异常；
   上游任意字符串会被哈希为匿名 ID。
3. `events.py`：`VisionEvent` 只填契约允许的字段，所有事件描述均为"疑似线索 + 请人工复核"。
4. `timing.py`：`simulation_only` 恒为 True，绝不接真实信控。

## 事件覆盖（Issue #4）

`NO_HELMET`、`RED_LIGHT_RUN`、`WRONG_WAY`、`LINE_CROSSING`、
`ILLEGAL_PASSENGER`、`LANE_OBSTRUCTION`、`CROWD_CONGESTION`、`LINE_PRESSING`。

**越线判定语义**（review 修正后）：
- 只看**最新一步**轨迹 `(trajectory[-2], trajectory[-1])` 是否跨线，绿灯正常过线后
  变红灯不会用历史轨迹误判闯红灯；
- `stop_line_kind=signal_stop`（默认）：仅红灯期越线报 `RED_LIGHT_RUN`，
  绿灯正常通过**不报违规**；
- `stop_line_kind=no_cross`：禁越实线/警戒线，任意灯态越线报 `LINE_CROSSING`。
- 红灯判定优先级：注入的 `lamp_provider` 返回 RED，否则由画面灯色检测推导。

其他边界规则：未戴头盔用「头盔自身面积重叠率 ≥0.5 且位于骑手框上半部」关联并回写
`helmet_seen`，仅对骑手/二轮车乘员判定，步行 person 不报；违规载人仅二轮车；
逆行需方向余弦 ≤ −0.7；占道按持续 ≥1.5s + 最近窗口位移包络判定（不是固定帧数）；
压线仅车辆且限红灯期或禁越线。以上阈值均在 `SceneConfig` 中可配。

## 跨点位迁移（04-12）

使用新 `SceneConfig` 装配 `PerceptionService`。`load_scene_config()` 支持 YAML/JSON，
点位配置由简浩在 `configs/sites/` 维护。

内置 `SimpleTracker` 在站点或标定变化时自动清除旧轨迹。外接 `TrackerPort` 实例
首次接入时绑定完整 `SceneConfig`，切换站点或标定时须创建新的跟踪器实例。
旧服务关闭后，仍存活的跟踪器保留绑定。跨场景装配时会抛出 `ValueError`。
外接跟踪器须支持 Python 弱引用，这样跟踪器销毁后绑定会自动释放。若实现定义了
`__slots__` 且基类不支持弱引用，在 `__slots__` 中加入 `"__weakref__"`。

## 本地测试

CI 有 pytest 时：

```bash
python -m pytest -v tests/unit/test_perception_contract.py
```

无 pytest 时，测试函数只用 `assert`，可由标准库脚本直接调用。
