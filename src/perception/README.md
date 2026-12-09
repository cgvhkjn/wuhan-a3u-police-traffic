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

## 真机帧源

默认相机为 `/hal/head_stereo_left_fisheye_camera/rgb`（2400×1800 @ 30FPS）。
`ROS2TopicFrameSource` 只在实例化时导入 `rclpy`，无真机环境不会报错。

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

红灯判定优先级：画面检测到红灯 **或** 注入的 `lamp_provider` 返回 RED；
红灯期越停止线输出 `RED_LIGHT_RUN`，其他越线输出 `LINE_CROSSING`，两者互斥避免重复告警。

## 跨点位迁移（04-12）

只替换 `SceneConfig` 中的车道多边形、许可方向、停止线与区域配置，判定逻辑不变。
`load_scene_config()` 支持 YAML/JSON；点位配置由简浩在 `configs/sites/` 维护。

## 本地测试

CI 有 pytest 时：

```bash
python -m pytest -v tests/unit/test_perception_contract.py
```

无 pytest 时，测试函数只用 `assert`，可由标准库脚本直接调用。
