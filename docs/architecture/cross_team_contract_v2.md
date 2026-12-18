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
  - `src/contracts/ports.py`：`OfflineMediaCheckPort`（`media_ready(file_name: str) -> bool`）、`AudioCancelScopePort`（`cancel_scope(is_cancelled: Callable[[], bool])`）、`RobotAudioPort`、`RobotMotionPort`、`RobotNavPort`
- **统一回执语义**：
  1. **明确受理（ACCEPTED）**：动作返回 `True`；语音/导航返回 `(True, non_empty_id)` → 登记活跃任务/追踪号并承担停机取消责任。
  2. **明确拒绝（REJECTED）**：动作返回 `False`；语音返回 `(False, trace)` 且 `trace.strip().upper() not in ("UNCONFIRMED", "CANCELLED")`；导航返回 `(False, ...)` → 允许按规则执行动作补偿复位或显式记录 `REJECTED`，不得盲目当成功。
  3. **提交前取消拦截（CANCELLED）**：音频端口在进入传输前于提交临界区确认已取消时返回 `(False, "CANCELLED")` → 编排层立即按 `"cancelled"` 结算（绝不降级离线，动作触发补偿复位，叫号按未播报 `INTERRUPTED` 结算、禁止按已播报结案）。
  4. **结果未知（UNCONFIRMED）**：返回 `(True, "")`（缺号）、`(False, "UNCONFIRMED")` 或调用超时/抛异常 → **严禁盲目重发**；导航锁定缺号未知态，语音按 `UNCONFIRMED` 留票待人工核实。
- **离线媒体预检（P0-07 / P2-05）**：
  - `hardware` 模式下且 `network_mode != "online_lan"` 或 `prefer_offline_audio=True` 时，必须注入 `offline_speech_port` 且 `audio_port.media_ready` 必须可调用；
  - `media_ready` 缺失、不可调用、返回非字面布尔 `True` 或抛异常时，**严禁静默跳过**，必须在 `play_motion` 前直接拦截（业务 RPC 为 0）。
- **失效信号、提交边界与补偿（P0-05 / P1-05）**：
  - 编排层在每次 `play_tts` / `play_media_file` 紧邻调用前（含读取 `_clock_ms()` 后）再次复检取消状态，并通过可选 `AudioCancelScopePort.cancel_scope(is_cancelled)` 将当前控制代次失效信号透传至音频适配层提交临界区；
  - 适配层同步 `transport`/`httpx.request` 传输调用以 `commit()` 临界区为线性化点，严禁持锁等待网络收发（以免慢网络阻塞急停）；对于极端调度或真实网络下晚于 `StopPlay` 到达对端的请求，由编排层已受理回执强制补停（`StopTTSTraceId(actual)`）及补停失败留痕 `STOP_INCOMPLETE` 锁死恢复收口；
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
1. **安全告警跨周期锁存与事件级急停确认（PR #41 已合入 `main`｜P0-01 / P1-02）**：
   - 编排层已直接对接 PR #41 新增的 `pending_software_estop_id`、`pending_hardware_estop_id` 与 `acknowledge_hardware_estop(event_id)`（同时兼容 `SafetySnapshotPort`）：同码风险在正常快照后换号重现必触发新一轮处置；仅在编排确认锁定且本地停机通道无未确认残留后调用 `acknowledge_hardware_estop(event_id)`。
2. **P0-05 取消透传对接（PR #44 协同）**：编排层已在 `SyncActionAudioExecutor` 的每次音频调用前复检取消并通过可选 `AudioCancelScopePort.cancel_scope(is_cancelled)` 透传当前控制代次取消函数；请在 `A3UAudioAdapter` 实现可选 `cancel_scope(is_cancelled)` 并在 `commit()` 临界区内联合核对 `is_cancelled()`，被提交前取消拦截时返回 `(False, "CANCELLED")`（禁止回退离线且避免叫号误判为 `UNCONFIRMED`）。

### 发给尹文卓（`src/perception/`）
1. **帧级来源绑定（PR #40 Draft 已核对｜P1-09 / P2-04）**：
   - 编排层已兼容读取 `scene.source_site_id`（优先于 `scene.scene_id`）及 `bound_site_id`，与 PR #40 的 `SceneConfig.source_site_id` 和 `TrafficFlowSnapshot.source_site_id` 无缝对接。
2. **剩余待补项**：请补齐 P1-09 旧感知实例复用/隐藏来源拦截、P1-16 相机并发互斥与重复关闭、P2-01 全入口布尔/非有限数校验、P2-02 窄车道越线、P2-03 长时间停线后取消 Draft。

### 发给汪佩琦（`src/hall_service/`、`src/dashboard/`）
1. **PR #42 全部 4 项跨组请求已在编排侧对接完成（P1-06 / P1-10 / P1-13 / P2-08）**：
   - **P1-10**：编排硬件准入检查与 `handle_hall_query()` 直调路径均已接入 `kb.supports_site(config.site_id)` 及 `kb.query_approved_kb_for_site(req, threshold, site_id=config.site_id)`；
   - **P1-06**：大厅问答审计 `metadata` 已同步写入 `selected_doc_id` 与 `audio_accepted`（静音或 `unconfirmed` 为 `None`，来源未核验拒播为 `False`，其余为实际布尔回执）；
   - **P1-13**：编排构造器在传入真实队列与 SQLite 审计存储且尚未绑定时，自动调用 `queue.bind_recovery_store(config.site_id, audit_port)`；
   - **P2-08**：编排已公开 `get_business_readiness() -> tuple[bool, dict[str, str]]` 并在 `get_runtime_snapshot()` 输出 `business_ready` 与 `readiness_issues`，看板 `app.py:_business_ready()` 可直接消费。

### 发给简浩（`tests/scenarios/`、`tests/soak/`、`configs/sites/`）
1. **五条宣传清理分支与并发验收口径**：`command_rejected`、`signal_stale`、`command_conflict`、`action_missing`、`phase_switch_cleanup` 均在清理开始原子递增 `_state_epoch` 并登记 `stop_in_flight`，具体阻塞点、计数与审计期望详见任务 01 回报清单。
2. **旧压测与模拟数据适配**：
   - `tests/soak/soak_runner.py` 中 `cycle_no % 30 == 0` 在 `now_ts + 130` 触发提醒而前次虚拟声画偏斜高达 `220 ms`，拿掉编排层错误 `max` 钳位（P1-07）后会真实报出 `unknown_duration_ms`，请按真实步进或同源时钟调整压测时序；
   - 场景测试中构造 `TrafficFlowSnapshot` 须显式传入 `source_site_id=config.site_id`（P2-04），`test_offline_admission.py` 的模拟替身须补齐 #38 `site_id`/用途回显与正式硬件启动条件（P0-07）。
