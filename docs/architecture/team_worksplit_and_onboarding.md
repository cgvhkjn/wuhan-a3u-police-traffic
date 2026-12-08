# 念头通达队 · 任务隔离规范与各队员开工指南

> **原则**：接口由队长统一冻结在 `src/contracts/`，各成员严格只在自己的目录和特性分支开发，避免跨模块修改引发冲突，全部代码通过 PR 合并至 `main`。

---

## 一、目录所有权与分支隔离矩阵

| 成员 | 角色 | 专属工作目录（只改这里） | 建议分支名 | 需实现的 `src/contracts/ports.py` 接口 |
| :--- | :--- | :--- | :--- | :--- |
| **任玉印（队长）** | 总体架构、契约冻结、状态机仲裁与集成 | `src/contracts/`、`src/orchestrator/`、`docs/architecture/`、`.github/` | `feat/orchestrator-core` | 消费全部 Ports，冻结并维护 `MissionOrchestrator` |
| **吴鑫** | 机器人控制、导航与硬件适配 | `src/adapters/` | `feat/a3u-adapters` | `RobotMotionPort`、`RobotAudioPort`、`RobotNavPort`、`RobotSafetyPort`、`SignalSourcePort` |
| **尹文卓** | 视觉感知与交通态势配时研判 | `src/perception/` | `feat/perception-timing` | `PerceptionPort`、`TrafficTimingAdvisorPort` |
| **汪佩琦** | 审核知识库、双源叫号、本地看板与日志补传 | `src/hall_service/`、`src/dashboard/` | `feat/hall-dashboard` | `HallKnowledgePort`、`QueueCallPort`、`AuditLogPort` |
| **简浩** | 全场景验收用例、压测、跨点位配置与交付 | `tests/scenarios/`、`tests/soak/`、`configs/sites/`、`docs/acceptance/` | `feat/tests-deployment` | 基于 `MissionOrchestrator` 编排端到端与 8 小时压测脚本 |

---

## 二、各队员第一阶段（12/08–12/11）具体开工任务

### 1. 吴鑫（`src/adapters/`｜分支 `feat/a3u-adapters`）
- 对照 `docs/architecture/aimdk_v33_protocol_spec.md` 实现基于 `httpx` 的 AimDK V3.3 HTTP JSON RPC 客户端：
  - `A3UMotionAdapter(RobotMotionPort)`：封装 `SendMotionCommand`（播放/暂停/`cmd_reset` 复位）；
  - `A3UAudioAdapter(RobotAudioPort)`：封装 `PlayTTS`（检查 `≤1024B`）、`PlayMediaFile`（无网/离线首选）、`GetAudioStatus`、`StopTTSTraceId` 与 `HalAudioService/StopPlay`；注意兼容出参 `is_sucess` 拼写与返回的带随机后缀 `trace_id`；
  - `A3UNavAdapter(RobotNavPort)`：封装 `PlanningNaviToGoal` / `PlanningNaviToPose2D` / `ActionGetState` / `ActionPause` / `ActionResume` / `ActionCancel`，并保存 `task_id`；
  - `A3USafetyAdapter(RobotSafetyPort)`：封装 `SetEmergencyCommand(software_emergency_stop=True)` 与 `HDSService/GetAlertList`（并预留 ROS2 急停 Topic 监听）。
- 提供对应的本地模拟测试驱动（可在无真机时本地联调），并在 `tests/unit/test_adapters_*.py` 补单测。

### 2. 尹文卓（`src/perception/`｜分支 `feat/perception-timing`）
- 实现 `PerceptionPort`：
  - 基于开源检测底座（建议优先 Apache-2.0 的 `RT-DETR`/`YOLOX` 或遵守协议的 `YOLOv8`）+ `ByteTrack` + ROI 多边形标定；
  - 优先覆盖武汉 3.2 重点：**未戴头盔、闯红灯、逆行、越线、违规载人**（适配室外强光/反光及锥桶模拟路口）与**通道障碍、区域拥堵**；
  - **严守红线**：`VisionEvent` 中严禁采集/输出任何人脸、姓名、车牌等身份识别字段，仅使用匿名 `track_id`。
- 实现 `TrafficTimingAdvisorPort`（命中江岸交警大队真实需求 & 加分项 `WH-P1`）：
  - 读取 `configs/traffic_timing_plans_template.yaml` 格式的离线红绿灯方案库；
  - 结合 `TrafficFlowSnapshot`（匿名车流密度、排队长度、行人流量、时段）输出最优 `TimingRecommendation` 与可解释理由（严禁接真实信控）。

### 3. 汪佩琦（`src/hall_service/` & `src/dashboard/`｜分支 `feat/hall-dashboard`）
- 在 `src/hall_service/` 实现：
  - `ApprovedKnowledgeBase(HallKnowledgePort)`：基于 `BM25 + BGE-small-zh/FAISS`（纯本地无网运行）在审核知识库内检索，低于阈值或涉及审批裁量时返回 `needs_human_review=True`；
  - `DualSourceQueueService(QueueCallPort)`：支持授权测试接口与本地后台人工录入双源叫号。
- 在 `src/dashboard/` 实现：
  - `SQLiteAuditLogStore(AuditLogPort)`：以 `event_id` 为唯一主键持久化本地任务日志，支持断网本地留存与复连按 `event_id` 去重补传；
  - `FastAPI + HTML5/WebSocket` 本地复核看板（建议内置**领导探班演示大屏视图**，直观展示实时画面、语音动作同步状态、离线红绿灯方案推荐与模拟信号灯、急停按钮及人工复核列表），仅通过 `MissionOrchestrator` 公开方法交互，不绕过状态机直接调用机器人硬件。

### 4. 简浩（`tests/scenarios/`、`tests/soak/`、`configs/sites/`｜分支 `feat/tests-deployment`）
- 基于 `configs/scene_template.yaml` 制作至少 2 套模拟点位配置（如 `configs/sites/jiangan_hall_01.yaml`、`configs/sites/jiangan_gate_slope_02.yaml`），演练 `04-12` 30 分钟内跨点位迁移并记录计时；
- 准备车管大厅 30 条标准问 + 10 条越界问测试集、模拟合规视频片段与 8 小时连续运行压测脚本（统计有效作业时长 `worken`、故障及人工介入记录）；
- 维护操作交付说明与现场物料核对清单（便携路由器、网线、旧地毯、防过载插排）。

---

## 三、接口变更与提交流程

1. **严禁直接向 `main` 强推**：每人从最新 `main` 拉出自己的特性分支开发，完成后发起 Pull Request，由队长 Review 后合入。
2. **如需修改 `src/contracts/`**：先在 GitHub 提 Issue 或在群内与队长（任玉印）对齐，由队长统一发版更新契约，防止破坏其他队友代码。
3. **提交前必跑检查**：
   ```powershell
   pytest -q
   ```
