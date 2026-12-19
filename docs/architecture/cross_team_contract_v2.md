# 跨组接口契约与联合联调规范（V2.1 · #43 复审整改基线）

> **维护责任人**：任玉印（编排与契约组，`src/contracts/`、`src/orchestrator/`、`docs/architecture/`）。
> **当前文档基线**：`main @ 39b1c2d`（含吴鑫 PR #41 `c0dde49`），编排工作分支 `feat/orchestrator-core`（复审对照 `1db6a91`，本轮整改持续更新）。
> **状态标注规则**：本规范严格区分 **`已实现`**（仅指已在 `src/contracts/` 或 `src/orchestrator/` 落地并通过本地离线测试）、**`仅约定`**（契约已冻结，对方目录尚未或未证实全部接入）与 **`待联合验证`**（须跨组隔离树合并后由简浩在同一 SHA 复验）。**离线仿真与模拟端口通过绝不代表真机获准上电。**

---

## 一、可转发给各组的跨组接口总表

### 1. 给吴鑫（`src/adapters/`｜安全、语音、导航、运动与 RPC 适配）

| 接口 / 字段 | 所在模块与状态 | 类型 / 签名 / 默认值 | 输入来源 / 消费方 | 状态码 / 异常 / 幂等与兼容规则 | 正反例与关联编号 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `pending_software_estop_id` | `A3USafetyAdapter` 属性（PR #41 已有；编排 `已实现` 消费） | `str \| None`，无待办为 `None` | 生产：吴鑫；消费：任玉印 `SM._inspect_safety_state` | 纯只读，不得因读取清空；仅在 `trigger_software_estop()` 成功送达设备后清除。旧端口缺此属性时回退 `None`。 | 正例：H1 触发后产生 `sw_1`，软急停成功后清空；反例：软急停失败却清空。(`P0-R01`, `P0-R03`, `P1-R05`, `P1-R06`) |
| `pending_hardware_estop_id` | `A3USafetyAdapter` 属性（PR #41 已有；编排 `已实现` 消费） | `str \| None`，无待办为 `None` | 生产：吴鑫；消费：任玉印 `SM._inspect_safety_state` | 表示**未消费的硬件/A2000003 安全事件 ID**；与 `snapshot_seq`、风险代次、处置代次、人工恢复凭据严格区分。 | 正例：瞬时硬停消退前已产生 `hw_1`，编排未核清停机前保持非空；反例：并发读者提前清掉 `hw_1`。(`P0-R01`, `G22`, `G23`) |
| `acknowledge_hardware_estop(event_id)` | `A3USafetyAdapter` 方法（PR #41 已有；编排 `已实现` 严格条件消费） | `(event_id: str) -> bool` | 消费：仅允许**当前轮次安全处置者**在 `SM._lock_on_safety_risk` 内调用 | **严格边界**：仅当本轮处置者的软件急停（若需）、停音、复位、全部已知与在途导航/执行均已核清、且 `event_id` 仍等于本轮处理 ID 时才可调用；并行读者与旧 ID 严禁调用。ACK **仅表示软件已消费**，绝不自动解除设备急停或转 `AUTO`。返回 `False` 或抛异常时视为 ACK 失败，编排记录可观测失败审计（`safety_ack_failed`）并保留待重 ACK 集合仅重试欠项。 | 正例：HAL 返回 False 时 0 次 ACK，补停成功后仅对同 `hw_1` ACK；反例：线程 A 卡在软急停前，线程 B 提前 ACK。(`P0-R01`, `G22`, `G23`) |
| `SafetySnapshot` & `SafetySnapshotPort` | `src/contracts/models.py`, `ports.py`（契约与消费 `已实现`；适配生产 `仅约定`） | `SafetySnapshot(healthy: bool, emergency_state: EmergencyState, snapshot_seq: int >= 1, active_alerts=[], pending_critical_alerts=[], hds_rate_limited=False, sw_event_id=None, hw_event_id=None, observed_monotonic_ms=None)` | 生产：吴鑫（可选实现）；消费：任玉印 `SM._inspect_safety_state` | **严禁无参默认构造充当健康证据**（`healthy`/`emergency_state`/`snapshot_seq>=1` 必填且严格字面类型）。编排拒绝倒序（`seq < max_seen`）和同序异内容；同序同内容幂等。`acknowledge_critical_alerts(seq)` 返回 `False` 或抛异常须保留本地处置责任并重试。 | 正例：`seq=7` 危险后收到 `seq=6` 正常快照被拒；反例：`SafetySnapshot()` 直接被采信为健康。(`P1-R19`, `P0-R01`) |
| `has_internal_rate_limit` | 安全端口公开布尔属性（契约与消费 `已实现`；适配生产 `待联合验证`） | `bool`（必须字面 `True` 才免除编排限频） | 生产：吴鑫；消费：任玉印 `SM._inspect_safety_state_guarded` / `SM.poll_safety_monitors` | **禁止把方法存在（`get_safety_snapshot`）或私有属性（`_hds_gate`）当作限频保证**。未显式声明 `has_internal_rate_limit is True` 的快照端口在 `poll_safety_monitors`（含 `force_consume=True`）、`run_self_check`、`confirm_recovery`、`_evaluate_safety_clear` 全部入口均由编排按**设备实例 + 单调时钟**统一强制 `>= 5.0 s`（4.999 s 拦截，5.000 s 放行；失败预占位与并发单飞均不突破；墙钟回拨/前跳绝不穿透；急停与已有待办/未核清停机欠项处置不被限频；急停锁定后 5 s 窗内拒绝复用锁定前旧缓存放行恢复）。真机 `A3USafetyAdapter` 须显式声明 `has_internal_rate_limit = True` 以避免编排与适配双重限频在墙钟微调/回拨下互相阻塞。 | 正例：无内置限频自定义快照端口 1 ms 内并发主管/自检/恢复/`force_consume` 及墙钟回拨仅发 1 次底层请求；反例：凭 `callable(get_safety_snapshot)` 或 `_hds_gate` 跳过限频。(`P1-R20`) |
| 五类标识严格区分 | 全安全链路约定（编排 `已实现`；跨组 `待联合验证`） | ① `event_id`（`sw_event_id`/`hw_event_id`）<br>② `snapshot_seq`（快照单调序号）<br>③ `risk_epoch` / `_state_epoch`（控制代次）<br>④ `op_seq`（停机操作单调序号）<br>⑤ `pending_recovery_event_id`（当前事件人工恢复凭据） | 跨组共享 | 任何一项不可相互替代：消费 `hw_event_id` ≠ 释放 `pending_recovery_event_id`；`snapshot_seq` 推进 ≠ 核清本地未确认 `op_seq` 停机通道。 | 参见 `P0-R01`, `P0-R06`, `P1-R06`, `P1-R17` |
| 动作 / 语音 / 导航三态与取消域 | `RobotMotionPort`, `RobotAudioPort`, `RobotNavPort`, `AudioCancelScopePort`（编排与契约 `已实现`；适配 `cancel_scope` `待联合验证`） | `cancel_scope(is_cancelled: Callable[[], bool]) -> AbstractContextManager[None]`；语音/导航回执：`(True, non_empty_id)` 受理；`(False, "CANCELLED")` 提交前拦截；`(False, "UNCONFIRMED")` / `(True, "")` / 异常 / 非布尔 未知；其余 `(False, ...)` 明确拒绝 | 编排 `EX` 沿全部 6 处音频调用与 `media_ready` 预检透传 `cancel_scope`；吴鑫在 `A3UAudioAdapter` 最终提交临界区与重试处执行 | **`(False, "UNCONFIRMED")` 严格优先于一般 `False`**（严禁重发/降级离线，导航锁定未知态阻断第二笔派发，语音按 `UNCONFIRMED` 留票）；提交前拦截返回 `(False, "CANCELLED")` 不降级离线、动作补偿复位、叫号按 `INTERRUPTED` 结算。同步阻塞传输以 `commit()` 临界区为线性化点，急停严禁等待慢网络收发；已进入传输者由实际回执强制补停 + `STOP_INCOMPLETE` 兜底。 | 正例：二次 `media_ready` 阻塞期间触发急停返回后放行，`PlayMediaFile` 新增 0；导航抛超时后第二笔导航派发为 0。(`P0-R04`, `P0-R08`, `P1-R09`, `P1-R10`) |
| `OfflineMediaCheckPort.media_ready` | `ports.py`（`已实现`） | `(file_name: str) -> bool` | 生产：吴鑫；消费：任玉印 `EX._check_offline_media_ready` | 必须返回字面 `True`（`1`、`"true"`、`None`、不可调用、缺失或抛异常一律判未就绪，动作与音频 RPC 均为 0）。强制离线时禁止退回在线 `PlayTTS`。 | `P0-R09`, `P1-R10`, `P2-05` |
| 软急停解除与瞬时 ROS 锁存 | `A3USafetyAdapter`（吴鑫牵头，`待联合验证`；编排消费侧 `已实现`） | 传输提交顺序 + 有线触发禁发解除 + 脉冲锁存 | 生产：吴鑫；消费：任玉印 | 编排不把 `trigger_software_estop()` 返回 `False` 等同“设备未收到”（仍记未确认软急停并保持锁定）；假传输不得留下 `[True, True, False]` 旧解除结尾。 | `P0-R12` |

---

### 2. 给汪佩琦（`src/hall_service/`、`src/dashboard/`｜知识库、双源叫号、看板与 SQLite）

| 接口 / 字段 | 所在模块与状态 | 类型 / 签名 / 默认值 | 输入来源 / 消费方 | 状态码 / 异常 / 幂等与兼容规则 | 正反例与关联编号 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `HallKnowledgeSitePort` 与正式准入证明 | `ports.py`, `SM._evaluate_hardware_readiness`, `SM.handle_hall_query`（编排 `已实现`；#42 `待联合验证`） | `supports_site(site_id: str) -> bool`；`query_approved_kb_for_site(req, threshold, *, site_id: str) -> HallQueryResult`；只读属性 `site_id`、`is_demo_only`、`doc_count`（或 `site_doc_count(site_id)`）、可选 `has_formal_review_proof` | 生产：汪佩琦 `ApprovedKnowledgeBase`；消费：任玉印 `SM` 与 `cli.py` | `hardware` 模式严禁“缺属性即放行”：须同时证明非 `demo_only`、支持当前 `site_id`、本站已审核正式条目数 `> 0` 且 `health_check() is True`。合法未预绑定（`site_id=None`）但 `supports_site(cur) is True` 且本站正式条目 `> 0` 允许通过。`cli.py` 已对齐正式加载策略（仅 `documents` 列表、强校验 `approved_by`/`approved_at <= today`/`site_ids`/非 truthy `demo_only`）。 | 正例：同站正式库直调与 CLI 加载数一致 > 0；反例：空假替身无证明、字符串 `demo_only="true"`、`entries` 错结构全被拒。(`P0-R09`, `P1-R18`) |
| `HallQueryResult` 来源、三值 `audio_accepted` 与拒播原因 | `models.py`, `SM.handle_hall_query`（编排 `已实现`；看板对齐 `待联合验证`） | `result.site_id: str`、`selected_doc_id: str`、`block_reason: str`；审计 `metadata`：`audio_mode`、`block_reason`、`audio_accepted: True \| False \| None`、`source_verified: bool` | 生产：汪佩琦；消费与二次校验：任玉印 `SM` | **所有路径（含低置信、`needs_human_review=True` 与静音）先核验站点归属**；越站或来源不可核验时清空外站 `answer_text`/`matched_doc_ids`/`checklist_items`/`selected_doc_id`/`offline_audio_file`，零播报、1 次人工复核。仅在唯一且可信证据时输出 `selected_doc_id`。`audio_accepted` 三值：`True`（非静音受理）、`False`（非静音拒播或失败）、`None`（静音展示或 `unconfirmed` 未知）。 | 正例：错站低置信问答不泄出外站清单；静音叠加不可核验仍 `FALLBACK_HUMAN` + `block_reason="source_unverified_blocked"` + `audio_accepted=None`。(`P1-R16`, `P2-R03`) |
| `QueueCallPort.bind_recovery_store` 既有绑定核实 | `SM.__init__`, `SM.handle_queue_call`（编排 `已实现`；#42 `待联合验证`） | 公开只读属性约定：`recovery_site_id` / `site_id` / `bound_site_id` 与 `recovery_store`（兼容 `_site_id` / `_recovery_store`）；`bind_recovery_store(site_id, store)` | 生产：汪佩琦 `DualSourceQueueService`；消费：任玉印 `SM` | 构造及取票前必须核验：未绑定则首次合法绑定；同站同存储实例幂等放行；已绑定**异站**或**不同存储实例**直接抛 `ValueError` 拒绝装配/取票，原票不变、错站零播报。 | 正例：同站同库重装通过；反例：预绑 1F 且含 B101 的队列装进 8F 构造即拒。(`P1-R13`) |
| `QueueAttemptSettlementPort` 唯一结算时序 | `ports.py`, `SM.handle_queue_call`（编排 `已实现`；看板联调 `待联合验证`） | `track_attempt(*, require_receipt=...)`、`claim_manual_call(rec)`、`finish_attempt(attempt, retry_reason=..., receipt_confirmed=..., audit_event_id=...)` | 最外层调用方为唯一结算者（HTTP 路由由看板 `_complete_queue_call` 结算；直调无外层 `require_receipt` 时由编排结算） | ① 外层 `attempt.require_receipt=True` 时，编排内层**绝不传 `receipt_confirmed=True` 替外层结案**，也不在 `append_event` 失败时传 `AUDIO_FAIL` 绕过 `require_receipt` 提前放出待重试票（仅在抢占/写失败时标 `INTERRUPTED`/`UNCONFIRMED` 交最外层退出结算）；② 编排直调（最外层）写 `append_event` 后须核验持久化回执真实存在（支持 `query_recent` 的存储须查证同 `event_id` + 同站 + 同窗口 + 同结果），假 `append_event=True` 未落库一律按 `UNCONFIRMED` 留票；③ `_call_queue_finish` 先解析签名再调用，**严禁捕获业务异常（`TypeError`/`ValueError`）降参二次调用**。 | 正常仅结算 1 次；外层未退出 `pending_retries == []`；无可信回执退出后恰有 1 条 `UNCONFIRMED` 且不进 `recent_calls`；人工结案播放 0。(`P1-R14`, `P1-R15`, `G24`, `G25`, `G26`) |
| `get_business_readiness()` / `get_runtime_snapshot()` 与恢复鉴权 | `SM.get_business_readiness`, `SM.get_runtime_snapshot`, `SM.confirm_recovery`（编排 `已实现`；看板 `event_id` 透传 `待 #42 对齐`） | `get_business_readiness() -> tuple[bool, dict[str, str]]`；快照含 `service_alive: True`、`business_ready: bool`、`readiness_issues: dict[str, str]`、`pending_recovery_event_id: str \| None`、`recovery_auth_required: bool`；`confirm_recovery(operator_id, note, now_ms, *, event_id=None, authorized=True, auth_token=None) -> bool` | 生产：任玉印；消费：汪佩琦 `dashboard/app.py` | 慢外部检查（KB/审计）全部置于 `self._lock` 之外，严禁阻塞急停。非演示恢复（`hardware` 或存在待确认底层急停事件 `hw_event_id`/`sw_event_id`）**强制要求**：① 非空非默认具名操作员（拒绝 `""`/`"default"`/`"operator"`/`"anonymous"`/`"dashboard_operator"` 等）；② `authorized is True`；③ `event_id == pending_recovery_event_id`（拒绝空/旧事件重放）；④ `hardware` 模式下若未配置可信 `recovery_authenticator` 身份源，非演示恢复默认保持关闭并明确返回依赖缺失原因。**看板 `/api/recovery` 契约**：`RecoveryBody` 须显式接收可选 `event_id: str \| None = None`（及可选 `auth_token`）并原样透传给 `confirm_recovery(..., event_id=body.event_id)`；状态接口与 WebSocket 须暴露当前 `pending_recovery_event_id` 供授权操作员核验绑定，严禁跳过服务端鉴权或在生产态默认放行空请求 `{}`。 | 仿真 ESTOP 与就绪硬件替身各端就绪一致；空请求、默认身份、旧事件重放恢复均返回 `False` 且新增业务 0；HTTP 携带当前正确 `event_id` + 具名操作员与直调一致成功恢复。(`P0-R01`, `P0-R11`, `P1-R17`) |
| 审计与异常出口脱敏及演示配时源 | `compliance.py`, `SM._log`, `SM.handle_traffic_timing_step`, `dashboard/app.py`, `dashboard/demo.py`（编排与异常纵深脱敏 `已实现`；看板 `_invoke` 统一脱敏 `待 #42 对齐`） | `redact_audit_text` / `redact_audit_value`（覆盖手机号、身份证号、车牌号，递归作用于 `summary`、`human_annotation`、`snapshot_ref`、`metadata` 嵌套与异常文本） | 编排在审计写入与外部端口异常重抛前先脱敏；看板 HTTP `_invoke()` 等异常响应出口须做二次脱敏并返回安全摘要/业务错误码，禁止裸露 `str(exc)` | 任何出口（内存、日志、SQLite、HTTP、WebSocket）明文命中数 0，保留可诊断原因与合法关联 ID。演示 `SyntheticTraffic` 必须在生产端为快照绑定演示站点 `source_site_id`，禁止消费端代填。 | `P2-R04`, `P2-R01`, `G28` |

---

### 3. 给尹文卓（`src/perception/`｜感知与离线配时）

| 字段 / 属性 | 当前实际暴露情况 | 判定优先级与冲突规则（`SM.handle_traffic_timing_step`，`已实现`） | 兼容与注意事项 | 正反例与关联编号 |
| :--- | :--- | :--- | :--- | :--- |
| `TrafficFlowSnapshot.source_site_id` | `#40` 已在正常与降级快照中写入 | **必填采集来源**；去空白后为空 → `NO_VALID_DATA`、`estimated_queue_reduction_pct=0.0`、审计 `SNAPSHOT_SOURCE_MISSING` | 禁止消费端从 `config.site_id` 自动补源 | 快照缺来源直接拒推 (`P2-R01`, `G10`, `G12`) |
| `perception.scene.source_site_id` | `#40` 实际暴露于 `SceneConfig.source_site_id` | 纳入标定声明集合 `cal_sites`（先去空白） | **切勿假定 `#40` 必然暴露 `bound_site_id`**；若同时存在则全部参与一致性比对 | 参见下条 |
| `perception.bound_site_id` / `perception.site_id` | 可选公开绑定属性（不假定存在） | 与 `scene.source_site_id` **全部去空白后逐一比对，严禁 `or` 短路遮蔽冲突** | 若多个非空标定声明互相矛盾，或任一声明与 `snapshot.source_site_id` 矛盾 → `SOURCE_CALIBRATION_CONFLICT`；若内部一致但与 `config.site_id` 不一致 → `SITE_SOURCE_MISMATCH` | 期望 A、快照 A、`scene.source_site_id=B`、`bound_site_id="A"` 或 `" "` → 均报 `SOURCE_CALIBRATION_CONFLICT` (`P2-R02`) |
| `perception.scene.scene_id` | 仅供展示的场景名 | **已彻底移除作为站点来源回退**（不参与标定来源判定） | 仅改 `scene_id`（如 `view` vs `A`）不影响来源校验结果 | 给有效 A 快照配空标定声明、改 `scene_id` 结果保持一致 (`P2-R01`) |

---

### 4. 给简浩（`tests/scenarios/`、`tests/soak/`、`docs/acceptance/`｜独立验收与并发矩阵）

#### 4.1 五类宣传清理真实入口、阻塞点与期望观测表（`P0-R05` / `P0-04`）

| 清理分支 | 真实入口与触发条件 | 建议并发阻塞点（用线程事件/屏障） | 无抢占预期（场景 / 审计 `result` / 行为） | 叠加 `trigger_estop` / `takeover_manual` 预期 | 关联旧测试组 / 风险编号 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `command_rejected` | `handle_traffic_publicity_step(now_ms, command=AuthorizedCommand(..., authorized=False))` | 1）旧首播卡在 `audio.play_media_file` 或 `motion.play_motion` 回执前（尚无活动 trace）；2）清理卡在 `audio.stop_hal_audio` | `PAUSED` / `BLOCKED`（清理失败 `FAULT` / `STOP_INCOMPLETE`）；旧首播必被作废并补停，绝不报 `EXECUTED` | 保持 `ESTOP` 或 `MANUAL_OVERRIDE`（不被 `PAUSED` 覆盖）；急停优先，清理失败留 `STOP_INCOMPLETE` 与未确认锁 | `P0-R05`, `P0-04` |
| `signal_stale` | `handle_traffic_publicity_step(now_ms)` 且 `signal_port.get_latest_lamp_state()` 过期或 `UNKNOWN` | 同上（首播未返回或清理卡在 `stop_hal_audio`） | `FAULT` / `STOPPED_AND_REPORTED`（清理失败 `STOP_INCOMPLETE`），`fault_count += 1` | 保持 `ESTOP` / `MANUAL_OVERRIDE`，旧首播补停、计次准确 | `P0-R05`, `P0-04` |
| `command_conflict` | `handle_traffic_publicity_step(now_ms, command)` 且 `command.target_phase != lamp.phase` | 同上 | `PAUSED` / `STOPPED_AND_REPORTED`（清理失败 `FAULT` / `STOP_INCOMPLETE`） | 保持 `ESTOP` / `MANUAL_OVERRIDE`，绝不降级 | `P0-R05`, `P0-04` |
| `action_missing` | `handle_traffic_publicity_step(now_ms, command)` 且无匹配 `ApprovedActionUnit`（或指定不存在 `action_id`） | 首笔播放卡在回执前（此时 `active_trace_id=None`, `active_motion_id=None`，但 `_exec_in_flight` 非空） | 命中在途或旧活动时必作废旧许可并停机：`PAUSED` / `STOPPED_AND_SKIPPED`（无旧任务且无在途时 `SKIPPED`）；首播放行后绝不报 `EXECUTED` | 保持 `ESTOP` / `MANUAL_OVERRIDE`，补停失败锁未确认 | `P0-R05`, `P0-04` |
| `phase_switch_cleanup` | 先建立有效旧相位（如 RED），再切相（如 GREEN）且新动作与/或新语音均被拒（含跨场景插播配时/单通道视觉后切相） | 切相清理卡在 `stop_immediately` / `stop_hal_audio` | `PAUSED` / `REJECTED` 或 `PARTIAL`（清理失败 `FAULT` / `STOP_INCOMPLETE`）；旧相位通道必被停清 | 保持 `ESTOP` / `MANUAL_OVERRIDE`，旧通道不残留 | `P0-R05`, `P1-R11`, `P0-04` |

#### 4.2 五路业务调用计数与最小测试工厂约定
- **五路自动业务调用核查口径**：在 `SELF_CHECK`、`FAULT`、`ESTOP`、`MANUAL_OVERRIDE`、恢复核查窗口、过期安全读数或硬件未就绪期间，以下五路底层派发增量必须全部为 **0**：① 导航（`nav.navigate_to_goal`）；② 宣传（`motion.play_motion` + `audio.play_*`）；③ 视觉提醒（`handle_vision_events` 触发的动作/音频）；④ 问答播报（`audio.play_*`）；⑤ 叫号播报（`audio.play_*`）。
- **最小测试工厂**：优先复用 `tests.scenarios.helpers.build_scenario_orchestrator`；真实适配器联验统一连接假传输 `AimDKRpcClient(transport=...)`；硬件准入同时验收直接构造 `MissionOrchestrator(mode="hardware", ...)` 与 `build_orchestrator_from_files(...)`。
- **受限监控启动路径（`P0-R10`）**：首次自检失败或 `ESTOP` 停止主管后，通过 `supervisor.start_monitoring_only()` 仅启动安全巡检线程（不解除业务锁、零业务派发），故障修好后再经授权 `confirm_recovery(...)` 恢复。
- **启动自检安全读取统计口径（`P0-R02`）**：为防止慢端口健康检查期间发生物理急停被过期读数放行，`run_self_check()` 固定执行 2 次 `get_emergency_state()` 读取（1 次首检 + 1 次提交 `IDLE` 前本地安全态复核，不额外发起 HDS 告警请求）。验收统计**绝不可**为凑旧基线 `361`/`3` 而移除提交前复核；建议将“运行期周期安全巡检次数”与“启动自检读取次数（预期 2 次）”分开计数（若沿用合并口径则 360 周期含自检为 `362`，漏第 3 周期含自检为 `4`）。

---

## 二、当前实现状态核对矩阵（诚实标注）

| 能力域 | 编排与契约（`src/contracts/`, `src/orchestrator/`） | 跨组协作与联合验证状态 |
| :--- | :--- | :--- |
| 安全锁存、延迟 ACK、事件恢复凭据（`P0-R01`, `P1-R17`） | `已实现`（本轮整改） | `待联合验证`（需与吴鑫 #44、汪佩琦看板恢复接口及 G22/G23 联验） |
| 启动/恢复新鲜安全复核与主管双失联（`P0-R02`, `P0-R03`） | `已实现`（本轮整改） | `待联合验证`（需真实 `A3USafetyAdapter` 假传输联验） |
| 导航三态、首播清理、分目标停机与迟到屏障（`P0-R04`~`P0-R07`） | `已实现`（本轮整改） | `待联合验证`（需简浩 15 格与 225 组并发矩阵联验） |
| `AudioCancelScopePort` 与二次预检取消（`P0-R08`） | 契约与编排透传 `已实现` | `待联合验证`（吴鑫需在 `A3UAudioAdapter` 接入 `cancel_scope`） |
| 硬件准入、主管归属、受限监控启动、离锁检查（`P0-R09`~`P0-R11`） | `已实现`（本轮整改） | `待联合验证`（含吴鑫/汪佩琦真实端口硬件替身联验） |
| 恢复全检、自检/恢复互斥、风险去重与限频（`P1-R01`~`P1-R08`, `P1-R19`~`P1-R20`） | `已实现`（本轮整改） | `待联合验证` |
| 动作/音频三态、强制离线、跨场景通道、预检灯态（`P1-R09`~`P1-R12`） | `已实现`（本轮整改） | `待联合验证` |
| 异站队列、叫号唯一结算、转人工清外站、CLI 对齐（`P1-R13`~`P1-R16`, `P1-R18`） | `已实现`（本轮整改） | `待联合验证`（需含 FastAPI 环境验证 G24/G25/G26 与看板联调） |
| 感知来源去 `scene_id`、全字段冲突比对、脱敏（`P2-R01`~`P2-R04`） | 编排与脱敏 `已实现` | `待联合验证`（`P2-R01` 演示源需汪佩琦 `demo.py` 同步） |
