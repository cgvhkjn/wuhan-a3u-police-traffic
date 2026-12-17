# 跨组接口契约与安全门禁规范（V2 · 复审基线 `a0779a3`）

> **维护责任人**：任玉印（编排与契约组，`src/contracts/`、`src/orchestrator/`、`docs/architecture/`）。
> **目的**：基于复审任务 01（P0-02/03/04/06/07、P1-01~04/07/08、P2-04/05 及跨组协作项）冻结公共契约，明确生产方、消费方、缺值处理、兼容策略与正反例，杜绝宽松默认值掩盖未接通依赖。

---

## 一、契约清单与生产/消费约定

### 1. 安全快照与关键告警显式确认消费（吴鑫 → 任玉印｜协作 P0-01 / P0-02 / P1-02）

- **契约位置**：
  - `src/contracts/models.py`：`SafetySnapshot`
  - `src/contracts/ports.py`：`SafetySnapshotPort`（可选扩展，不破坏旧 `RobotSafetyPort`）
- **字段与方法**：
  - `SafetySnapshot`:
    - `healthy: bool`：安全通道与 HDS 是否健康可用（`False` 一律 fail-closed）。
    - `emergency_state: EmergencyState`：本次综合急停状态。
    - `active_alerts: list[HDSAlert]`：本次活跃告警列表。
    - `pending_critical_alerts: list[HDSAlert]`：适配层在 `health_check()` 或历次受控读取中已观察到、但尚未经编排确认消费的关键告警（`A2000003` / `H1_FATAL`）。
    - `snapshot_seq: int`：单调递增快照序号。
    - `hds_rate_limited: bool`：声明端口是否自带单调时钟 0.2 Hz 限频门控（替代脆弱的私有属性探测）。
  - `get_safety_snapshot() -> SafetySnapshot`：单次读取实时/受控快照。
  - `acknowledge_critical_alerts(snapshot_seq: int) -> None`：**仅当编排层已完成风险锁定（`ESTOP / HUMAN`）并登记处置责任后调用**；适配层据此释放 `<= snapshot_seq` 的已消费瞬时告警，未确认的停机通道仍须持续重试。
- **缺值处理与兼容策略**：
  - 未实现 `SafetySnapshotPort` 的旧/模拟端口：编排层回退依次调用 `health_check()`、`get_emergency_state()`、`get_active_alerts()`；
  - 限频门控判定优先级：`SafetySnapshot.hds_rate_limited` → 端口公开属性 `has_internal_rate_limit` → 过渡兼容 `hasattr(safety, "_hds_gate")`（待吴鑫提供 `SafetySnapshotPort` 后下线私有属性回退）。
- **最小正反例**：
  - 正例：`health_check()` 先读到瞬时 `A2000003`（`snapshot_seq=7`）并写入 `pending_critical_alerts`；5 秒后 HDS 返回空列表，但 `pending_critical_alerts` 仍保留 `A2000003` 直至编排锁定 `ESTOP` 后调用 `acknowledge_critical_alerts(7)`。
  - 反例：在编排锁定前直接清空缓存导致瞬时告警丢失；或在 `trigger_software_estop()` 失败时误把软件急停标为已核清。

---

### 2. 动作/语音/导航三态回执、媒体预检与失效取消信号（吴鑫 ↔ 任玉印｜协作 P0-05 / P0-07 / P1-05 / P2-05）

- **契约位置**：
  - `src/contracts/ports.py`：`OfflineMediaCheckPort`（`media_ready(file_name: str) -> bool`）、`RobotAudioPort`、`RobotMotionPort`、`RobotNavPort`
- **统一三态语义**：
  1. **明确受理（ACCEPTED）**：动作返回 `True`；语音/导航返回 `(True, non_empty_id)` → 登记活跃任务/追踪号并承担停机取消责任。
  2. **明确拒绝（REJECTED）**：动作返回 `False`；语音返回 `(False, trace)` 且 `trace.strip().upper() != "UNCONFIRMED"`；导航返回 `(False, ...)` → 允许按规则执行动作补偿复位或显式记录 `REJECTED`，不得盲目当成功。
  3. **结果未知（UNCONFIRMED）**：返回 `(True, "")`（缺号）、`(False, "UNCONFIRMED")` 或调用超时/抛异常 → **严禁盲目重发**；导航锁定缺号未知态，语音按 `UNCONFIRMED` 留票待人工核实。
- **离线媒体预检（P0-07 / P2-05）**：
  - `hardware` 模式下且 `network_mode != "online_lan"` 或 `prefer_offline_audio=True` 时，必须注入 `offline_speech_port` 且 `audio_port.media_ready` 必须可调用；
  - `media_ready` 缺失、不可调用、返回非字面布尔 `True` 或抛异常时，**严禁静默跳过**，必须在 `play_motion` 前直接拦截（业务 RPC 为 0）。
- **失效信号与补偿（P0-05 / P1-05）**：
  - 编排层通过 `cancel_scope` 将停止/急停/接管失效信号传递至动作派发、在线 TTS、离线回退与 `play_media_file` 每一处最终派发点前；
  - 同步单元动作已受理而音频明确拒绝时，执行器立即执行补偿 `reset_motion(unit.motion_id)`，若补偿复位失败则由编排锁定 `motion_reset` 未确认并写 `STOP_INCOMPLETE` 审计。
- **最小正反例**：
  - 正例：`audio_port.media_ready("traffic_red_publicity.pcm")` 抛 `TimeoutError` → `execute_unit` 返回 `audio_mode="offline_media_unavailable", motion_accepted=False, audio_accepted=False`，`SendMotionCommand`/`PlayMediaFile` 均为 0。
  - 反例：`audio_port.media_ready = "not_callable"` 或 `hardware` 模式下缺 `media_ready` 却跳过预检直接下发动作。

---

### 3. 感知独立来源绑定（尹文卓 → 任玉印｜P2-04 / 协作 P1-09）

- **契约位置**：
  - `src/contracts/models.py`：`TrafficFlowSnapshot.source_site_id: str = ""`（沿用已有字段）
  - `PerceptionPort` 实现方公开只读属性：`bound_site_id: str`（标定绑定的站点 ID；兼容回退读取 `scene.scene_id` / `site_id`）
- **生产方 / 消费方**：
  - 生产方（尹文卓，`src/perception/pipeline.py`、`flow.py`）：在采集与聚合帧时绑定标定所属 `site_id`，在 `get_flow_snapshot()` 输出的 `TrafficFlowSnapshot.source_site_id` 中写入真实采集来源站点，并暴露 `bound_site_id`。
  - 消费方（任玉印，`state_machine.py:handle_traffic_timing_step`）：直接调用与所有上层调用均强制校验：
    1. `snapshot.source_site_id` 为空 → **拒绝建议**（`NO_VALID_DATA`，收益 0，审计写明缺少独立来源站点，绝不输出“同站与自身不一致”的误导提示）；
    2. `calibration_site_id` 非空且与 `snapshot.source_site_id` 不一致 → **拒绝建议**；
    3. `snapshot.source_site_id != config.site_id` 或 `calibration_site_id != config.site_id` → **拒绝建议**；
    4. 审计 `metadata` 分开记录 `expected_site_id`、`snapshot_source_site_id`、`calibration_site_id`（均经脱敏清洗）。
- **缺值处理与兼容策略**：
  - **不再用空 `source_site_id` 视作默认合法**；未接入 `source_site_id` 的旧感知实例或旧模拟数据将明确降级为 `NO_VALID_DATA` + `SNAPSHOT_SOURCE_MISSING` 审计，倒逼生产方接通真实来源绑定。
- **最小正反例**：
  - 正例：1F 编排（`wuhan_jiangan_1f_ramp_junction_sim`）+ 1F 感知（`bound_site_id="wuhan_jiangan_1f_ramp_junction_sim"`）+ 快照 `source_site_id="wuhan_jiangan_1f_ramp_junction_sim"` → 正常输出模拟配时建议。
  - 反例：快照 `source_site_id=""` 或 `source_site_id="wuhan_jiangan_8f_hall_sim"` → 返回 `NO_VALID_DATA`、`estimated_queue_reduction_pct=0.0`，审计分开记录三个站点字段。

---

### 4. 大厅审核知识库站点/选中来源与叫号唯一结算入口（汪佩琦 ↔ 任玉印｜协作 P0-07 / P1-06 / P1-10 / P1-13）

- **契约位置**：
  - `src/contracts/models.py`：`HallQueryResult.selected_doc_id: str = ""`（沿用已有）、`HallQueryResult.site_id: str = ""`（新增）
  - `src/contracts/ports.py`：`QueueAttemptSettlementPort`
  - `HallKnowledgePort` 实现方公开只读属性约定：
    - `site_id: str | None`：知识库绑定的目标站点（编排直接调用 `handle_hall_query` 时核验，不依赖 Web 路由）；
    - `is_demo_only: bool`：是否加载了 `demo_only` 演示数据（兼容读取 `_allow_unscoped`）；
    - `doc_count: int`：当前站点可用已审核条目数（`hardware` 模式要求 `doc_count > 0` 且 `not is_demo_only`）。
- **问答消费端规则（P1-06）**：
  - 编排层在直接调用 `handle_hall_query()` 时即检查知识库 `site_id` 与返回结果的 `res.site_id`；若与当前 `config.site_id` 冲突（非 `"*"`）一律转人工；
  - 若 `not res.needs_human_review`，但答复来源无法核验（`matched_doc_ids` 为空、多候选缺 `selected_doc_id`、`selected_doc_id` 不在 `matched_doc_ids` 中、或显式 `offline_audio_file` 与站点映射冲突），**直接拒播（零语音派发，`audio_mode="source_unverified_blocked"`）并强制转人工**（`FALLBACK_HUMAN`）；
  - 合法转人工（`needs_human_review=True` 且来源/站点未越界）仅允许使用本站统一兜底音频，绝不采信文档自带音频。
- **叫号唯一结算入口（P1-10 / P1-13）**：
  - 无论来自 FastAPI 路由还是直接调用 `orch.handle_queue_call()`，均以编排层作为播报与 `finish_attempt` 的唯一结算入口；
  - 审计成功落盘后调用 `finish_attempt(attempt, retry_reason=..., receipt_confirmed=True, audit_event_id=entry.event_id)`；若审计写入返回 `False`（未确认持久化），按 `retry_reason="UNCONFIRMED", receipt_confirmed=False, audit_event_id=None` 留票待人工核实。
- **最小正反例**：
  - 正例：多候选 `matched_doc_ids=["KB_A", "KB_B"]`、`selected_doc_id="KB_A"`、`site_id=config.site_id` → 校验通过并播报 `KB_A` 对应离线音频。
  - 反例：直接调用 `orch.handle_hall_query(req)` 时多候选缺 `selected_doc_id`，或 `res.site_id="other_site"` → 拒绝播报文档音频并强制转为 `FALLBACK_HUMAN`。

---

## 二、可转发给各组的接口变更摘要

> 以下摘要可直接转发至对应成员，作为跨组对接与回归验收依据：

### 发给吴鑫（`src/adapters/`）
1. **安全快照与未消费告警（P0-01 / P1-02）**：建议在 `A3USafetyAdapter` 实现 `contracts.ports.SafetySnapshotPort`：
   - `get_safety_snapshot() -> SafetySnapshot`（返回 `healthy`、`emergency_state`、`active_alerts`、`pending_critical_alerts`、`snapshot_seq`、`hds_rate_limited=True`）；
   - `acknowledge_critical_alerts(snapshot_seq: int) -> None`（仅在编排确认锁定后释放已读瞬时关键告警，避免 `health_check()` 先读后被下一轮正常回包覆盖）；
   - 同步提供公开属性 `has_internal_rate_limit = True`。
2. **音频与三态回执（P0-05 / P1-05 / P2-05）**：保持 `A3UAudioAdapter.media_ready(file_name)` 无副作用实时核验；明确区分拒绝 `(False, trace)` 与未知 `(False, "UNCONFIRMED")` / `(True, "")`；适配侧单测中 `mode="hardware"` 的用例需使用真实非占位审批表、非演示知识库与有效监控器，或显式走 `mode="simulation"` 测纯适配逻辑。

### 发给尹文卓（`src/perception/`）
1. **帧级来源绑定（P1-09 / P2-04）**：
   - `PerceptionService` 增加公开只读属性 `bound_site_id`（返回标定绑定的 `scene.scene_id`）；
   - `get_flow_snapshot()` 产出的 `TrafficFlowSnapshot` 必须填充 `source_site_id = self.bound_site_id`（来源缺失或无效时置空或令快照无效）。编排层现已**拒绝 `source_site_id` 为空的快照**，不再靠宽松默认值放行。
2. **#36 文案收口**：将 `wrong_way_min_distance_px <= 0` 的报错文案补充 `> 0` / `大于 0` 字样与验收正则对齐。

### 发给汪佩琦（`src/hall_service/`、`src/dashboard/`）
1. **知识库来源与正式库标记（P0-07 / P1-06）**：
   - `ApprovedKnowledgeBase.query_approved_kb()` 正常命中时填充 `HallQueryResult.selected_doc_id = best_id` 与 `site_id = current_site`（转人工/低分/歧义置空）；
   - 暴露公开只读属性 `is_demo_only: bool` 与 `site_id: str | None`（供编排层在 `hardware` 启动门禁与直接调用路径校验，不依赖 Web 路由）。
2. **叫号统一结算（P1-10 / P1-13）**：
   - `DualSourceQueueService` 已基本对齐 `QueueAttemptSettlementPort`，编排层现已在 `handle_queue_call` 统一向 `finish_attempt` 透传 `receipt_confirmed` 与 `audit_event_id`；看板路由保持复用同一 `track_attempt` 上下文，不再绕过编排层重复结算。

### 发给简浩（`tests/scenarios/`、`tests/soak/`、`configs/sites/`）
1. **五条宣传清理分支与并发验收口径**：`command_rejected`、`signal_stale`、`command_conflict`、`action_missing`、`phase_switch_cleanup` 均在清理开始原子递增 `_state_epoch` 并登记 `stop_in_flight`，具体阻塞点、计数与审计期望详见任务 01 回报清单。
2. **旧压测与模拟数据适配**：
   - `tests/soak/soak_runner.py` 中 `cycle_no % 30 == 0` 在 `now_ts + 130` 触发提醒而前次虚拟声画偏斜高达 `220 ms`，拿掉编排层错误 `max` 钳位（P1-07）后会真实报出 `unknown_duration_ms`，请按真实步进或同源时钟调整压测时序；
   - 场景测试中构造 `TrafficFlowSnapshot` 须显式传入 `source_site_id=config.site_id`（P2-04），`test_offline_admission.py` 的模拟替身须补齐 #38 `site_id`/用途回显与正式硬件启动条件（P0-07）。
