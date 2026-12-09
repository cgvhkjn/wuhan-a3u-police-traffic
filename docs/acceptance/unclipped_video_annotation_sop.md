# 无剪辑演示视频人工操作标注规范（`04-03` / 赛段 1 验收标准作业说明）

> **核心原则**：武汉赛题 3 强调“人机协同边界清晰、诚实披露人工介入环节”。凡提交评审或用于江岸交警大队领导探班复盘的**一镜到底（无剪辑）演示视频**，必须同时在**视频画面、本地复核看板与本地审计日志（`AuditLogEntry.human_annotation`）**中如实标注所有人工操作，绝不将人工后台录入或人工复核包装为“全自动无人决策”。  
> **维护人**：简浩（`@xuchuan-0704`）｜**关联单号**：Issue `#2`

---

## 一、控制权与操作属性双态标注标准

| 环节类别 | 对应状态机控制权 | 画面/字幕标注前缀 | 本地审计日志必含字段 | 是否允许自动执行 |
| :--- | :--- | :--- | :--- | :---: |
| 审核知识库受控答复（标准问） | `ControlOwner.AUTO` | `[自动执行 · 受控知识库]` | `category="hall_query"`, `result="ANSWERED"` | 允许 |
| 越界审核问兜底转人工 | `AUTO -> 人工复核` | `[合规兜底 · 转人工审核]` | `result="FALLBACK_HUMAN"`, `human_review_required=True` | **严禁代替人工审批** |
| 授权测试接口叫号 | `ControlOwner.AUTO` | `[自动执行 · 授权测试接口叫号]` | `metadata.source="api"`, `human_annotation="授权测试叫号接口推送"` | 允许 |
| 工作人员后台表单人工录入叫号 | `ControlOwner.HUMAN` 触发 | `[人工操作 · 后台录入兜底叫号]` | `metadata.source="manual"`, `human_annotation` 含操作员编号 | 必须明确标注人工录入 |
| 隔离区标准手势 + 离线语音宣传 | `ControlOwner.AUTO` | `[自动执行 · 隔离区模拟灯态宣传]` | `metadata.audio_mode="offline_media"`, `start_skew_ms <= 500` | 仅限隔离区模拟灯态 |
| 违规/巡逻匿名视觉告警 | `AUTO -> 人工复核` | `[自动提醒 · 匿名线索待人工复核]` | `human_review_required=True`, `track_id` 匿名无身份信息 | **严禁身份识别与自动执法** |
| 交警离线红绿灯配时方案推荐 | `AUTO -> 模拟对照` | `[模拟研判 · 离线方案库推荐]` | `result="SIMULATION_ONLY"`, `simulation_only=True` | **严禁接入真实信控** |
| 手动随时停止 / 人工接管 / 急停 | `ControlOwner.HUMAN` | `[人工干预 · 随时停止/急停接管]` | `category="manual_stop" / "manual_takeover" / "estop"` | 人工最高优先级 |
| 异常清除后的人工确认恢复 | `HUMAN -> AUTO` | `[人工确认 · 现场核验后复位恢复]` | `category="manual_recovery"`, `human_annotation` 含操作员编号 | **严禁自动越权恢复** |

---

## 二、一镜到底（无剪辑）录像拍摄硬性要求

1. **禁止剪辑与加速**：演示片段须从启动自检（或任务下发）起连续录制至任务停止/人工恢复结束，画面角落建议保留系统实时时钟（精确到秒）或将本地复核看板大屏同框入镜。
2. **人工动作正面入镜或口播声明**：
   - 工作人员在电脑后台点击“人工录入叫号”“手动停止”“人工接管”“确认复核”或手持无线急停操作时，须在口播中明确说明“现在由工作人员执行人工操作”，或在录屏画面中清晰展示按钮点击与看板 `control_owner` 由 `AUTO` 切换为 `HUMAN` 的全过程。
3. **文件管理红线（`.gitignore` 约束）**：
   - 原始演示录像（`.mp4`/`.mov`/`.mkv`）与 ROS 录制包（`.mcap`/`.bag`）**严禁提交到 Git 仓库**，统一归档至团队离线移动硬盘/网盘，并在评审报告中引用对应片段编号与时间戳记录表。

---

## 三、演示视频人工操作时间轴登记模板

| 片段编号 | 录像时间戳（`mm:ss`） | 场景模式（`SceneMode`） | 操作属性（`AUTO` / `HUMAN`） | 具体操作与人工标注内容 | 对应日志 `category` / 验证结果 |
| :---: | :---: | :--- | :---: | :--- | :--- |
| `CLIP-01` | `00:00 - 00:25` | `SELF_CHECK -> IDLE` | `HUMAN` | 操作员触发启动自检，确认 8 楼旧地毯/离线局域网就位 | `self_check` / `PASS` |
| `CLIP-02` | `00:25 - 01:05` | `HALL_SERVICE` | `AUTO -> HUMAN` | 演示标准问受控答复 + 越界审批问转人工 + 后台人工录入叫号 | `hall_query` / `queue_call` |
| `CLIP-03` | `01:05 - 02:05` | `TRAFFIC_PUBLICITY -> ESTOP -> IDLE` | `AUTO -> HUMAN` | 演示隔离区离线 `.pcm` 语音+标准手势同步，随后执行手动停止/急停与人工确认恢复 | `traffic_publicity` / `estop` / `manual_recovery` |
| `CLIP-04` | `02:05 - 03:00` | `VIOLATION_ALERT / TRAFFIC_TIMING` | `AUTO -> HUMAN` | 展示匿名违规线索推送人工复核列表 + 离线红绿灯方案模拟信号灯推荐 | `vision_event` / `traffic_timing_recommendation` |
