# 无剪辑演示视频人工操作标注规范（`04-03` / 赛段 1 验收标准作业说明）

> **核心原则**：武汉赛题 3 强调“人机协同边界清晰、诚实披露人工介入环节”。凡提交评审或用于江岸交警大队领导探班复盘的**一镜到底（无剪辑）演示视频**，必须同时在**视频画面、本地复核看板与本地审计日志（`AuditLogEntry.human_annotation`）**中如实标注所有人工操作，绝不将人工后台录入或人工复核包装为“全自动无人决策”。  
> **维护人**：简浩（`@xuchuanKing`）｜**关联单号**：Issue `#2`

---

## 一、控制权（`control_owner`）与人工触发业务事件区分标准

> **状态机事实对齐（`src/orchestrator/state_machine.py`）**：在 `MissionOrchestrator` 中，**仅 `takeover_manual`（人工接管）与 `trigger_estop`（急停）会将 `control_owner` 切换为 `ControlOwner.HUMAN`**；而“工作人员后台录入叫号”与“手动随时停止”属于**人工触发业务事件/安全暂停**，看板 `control_owner` 保持 `ControlOwner.AUTO`，统一通过 `SceneMode`、`category` 与 `AuditLogEntry.human_annotation` 如实披露。

| 环节类别 | 状态机控制权（`control_owner`） | 交互属性分类 | 画面/字幕标注前缀 | 本地审计日志必含字段 | 是否允许自动执行 |
| :--- | :--- | :--- | :--- | :--- | :---: |
| 审核知识库受控答复（标准问） | `AUTO` | 自动业务执行 | `[自动执行 · 受控知识库]` | `category="hall_query"`, `result="ANSWERED"` | 允许 |
| 越界审核问兜底转人工 | `AUTO`（推人工复核队列） | 人工复核兜底 | `[合规兜底 · 转人工审核]` | `result="FALLBACK_HUMAN"`, `human_review_required=True` | **严禁代替人工审批** |
| 授权测试接口叫号 | `AUTO` | 自动业务执行 | `[自动执行 · 授权测试接口叫号]` | `metadata.source="api"`, `human_annotation="授权测试叫号接口推送"` | 允许 |
| 工作人员后台表单人工录入叫号 | `AUTO`（不移交控制权） | **人工触发业务事件** | `[人工录入 · 后台兜底叫号]` | `metadata.source="manual"`, `human_annotation` 含操作员编号 | 必须通过 `human_annotation` 披露 |
| 隔离区标准手势 + 离线语音宣传 | `AUTO` | 自动业务执行 | `[自动执行 · 隔离区模拟灯态宣传]` | `metadata.audio_mode="offline_media"`, `start_skew_ms <= 500` | 仅限隔离区模拟灯态 |
| 违规/巡逻匿名视觉告警 | `AUTO`（推人工复核队列） | 人工复核兜底 | `[自动提醒 · 匿名线索待人工复核]` | `human_review_required=True`, `track_id` 匿名无身份信息 | **严禁身份识别与自动执法** |
| 交警离线红绿灯配时方案推荐 | `AUTO`（模拟对照） | 模拟研判输出 | `[模拟研判 · 离线方案库推荐]` | `result="SIMULATION_ONLY"`, `simulation_only=True` | **严禁接入真实信控** |
| 手动随时停止（`stop_current_execution`） | `AUTO`（`SceneMode -> PAUSED`） | **人工触发业务暂停** | `[人工操作 · 随时停止当前任务]` | `category="manual_stop"`, `result="STOPPED"`, `human_annotation` 含操作员编号 | 人工随时可中止 |
| 人工接管 / 软硬急停（`takeover_manual` / `trigger_estop`） | **`AUTO -> HUMAN`** | **控制权移交（最高优先级）** | `[控制权移交 · 人工接管/急停锁定]` | `category="manual_takeover" / "estop"`, `human_review_required=True` | 人工最高优先级 |
| 异常/暂停清除后的人工确认恢复 | `PAUSED` 保持 `AUTO`；`MANUAL_OVERRIDE`/`ESTOP` 为 **`HUMAN -> AUTO`** | **人工确认恢复** | `[人工确认 · 现场核验后复位恢复]` | `category="manual_recovery"`, `human_annotation` 含操作员编号 | **严禁自动越权恢复** |

---

## 二、一镜到底（无剪辑）录像拍摄硬性要求

1. **禁止剪辑与加速**：演示片段须从启动自检（或任务下发）起连续录制至任务停止/人工恢复结束，画面角落建议保留系统实时时钟（精确到秒）或将本地复核看板大屏同框入镜。
2. **严格区分“人工触发业务事件”与“控制权移交”的口播与画面展示（防实拍穿帮）**：
   - **人工触发业务事件**（工作人员在后台执行“人工录入叫号”“手动随时停止”或“确认人工复核”）：口播须明确说明“现在由工作人员执行后台人工操作”，并在录屏中展示按钮点击、场景状态变更（如手动停止后 `SceneMode` 进入 `PAUSED`）以及看板审计列表中的 `human_annotation` 人工标注记录；**注意此时看板 `control_owner` 仍为 `AUTO`，口播切勿误称其切换为 `HUMAN`**。
   - **控制权移交与归还**（工作人员点击“人工接管”或触发软/硬无线急停，以及现场复位后的“人工确认恢复”）：须在口播和录屏画面中清晰展示看板 `control_owner` 由 `AUTO` 切换为 `HUMAN`（`SceneMode` 进入 `MANUAL_OVERRIDE` 或 `ESTOP`），以及人工确认复位后 `control_owner` 由 `HUMAN` 归还为 `AUTO`（`SceneMode` 回到 `IDLE`）的全过程。
3. **文件管理红线（`.gitignore` 约束）**：
   - 原始演示录像（`.mp4`/`.mov`/`.mkv`）与 ROS 录制包（`.mcap`/`.bag`）**严禁提交到 Git 仓库**，统一归档至团队离线移动硬盘/网盘，并在评审报告中引用对应片段编号与时间戳记录表。

---

## 三、演示视频人工操作时间轴登记模板

| 片段编号 | 录像时间戳（`mm:ss`） | 场景模式（`SceneMode`） | 控制权（`control_owner`） | 具体操作与人工标注内容（`human_annotation`） | 对应日志 `category` / 验证结果 |
| :---: | :---: | :--- | :---: | :--- | :--- |
| `CLIP-01` | `00:00 - 00:25` | `SELF_CHECK -> IDLE` | `AUTO` | 人工触发启动自检（`human_annotation` 记录操作员），确认 8 楼旧地毯/离线局域网就位 | `self_check` / `PASS` |
| `CLIP-02` | `00:25 - 01:05` | `HALL_SERVICE` | `AUTO` | 演示标准问受控答复 + 越界审批问转人工复核 + 后台人工录入叫号（`human_annotation` 披露） | `hall_query` / `queue_call` |
| `CLIP-03` | `01:05 - 02:05` | `TRAFFIC_PUBLICITY -> PAUSED -> ESTOP -> IDLE` | `AUTO -> HUMAN -> AUTO` | 演示离线 `.pcm` 语音+手势同步；先演示手动停止（`PAUSED`，`AUTO`），再演示急停/人工接管（`HUMAN`）及人工确认恢复（`AUTO`） | `traffic_publicity` / `manual_stop` / `estop` / `manual_recovery` |
| `CLIP-04` | `02:05 - 03:00` | `PATROL (或 IDLE) -> TRAFFIC_TIMING` | `AUTO` | 展示匿名违规线索推送人工复核列表（注：`handle_vision_events` 保持当前场景不自动切 `VIOLATION_ALERT`，仅显式 `start_scene` 时才进入该值）+ 离线红绿灯方案模拟推荐 | `vision_event` / `traffic_timing_recommendation` |
