# 三端部署拓扑与断公网大厅离线语音架构规范

> 适用场景：武汉市公安局江岸区分局交通管理大队（1F 室外门洞坡道 + 8F 室内车管大厅），现场均**无公网 Wi-Fi**，采用自备便携千兆路由器搭建 `offline_lan` 局域网。
>
> 适用平台：智元远征 A3 Ultra（开发版，AimDK V3.3），严格遵守 `docs/architecture/aimdk_v33_protocol_spec.md` 安全红线。

---

## 一、三端物理部署分工（不把业务全塞进 ADU）

| 计算节点 | 内网 IP / 规格 | 部署内容 | 严禁事项 / 隔离原因 |
| :--- | :--- | :--- | :--- |
| **外部便携笔记本 / 边缘主机**（主控与控制台） | 自备路由器局域网同网段（有线优先） | `MissionOrchestrator` 编排状态机、FastAPI 复核看板、SQLite 审计库、BGE/FAISS 知识库检索、站点声明式配置、8 小时压测脚本 | 机器人换电池或 ADU 重启时看板与 SQLite 不掉线、数据不丢；现场调试与跨点位切换最便捷 |
| **HDU**（音频与语音资产节点） | `10.42.10.10`<br>RK3588S2 · 16GB · 128GB | 官方 `TTSService` / `HalAudioService` + **大厅问答预置离线音频库（方案 A1）** + **轻量离线叫号单文件制备服务（方案 B2 字词拼接主推 / B1 纯 CPU Sherpa-ONNX 备选）** | 严禁 `apt` 或改系统内核配置；所有离线音频直接落在 HDU 本地 `/agibot/data/var/interaction/audio/`，零跨板传输 |
| **ADU**（导航与视觉节点） | `10.42.10.11`<br>NVIDIA Thor · 64GB · 358GB | 官方 `pnc`、`slam`、深度相机/雷达、软件急停 +（按需）高帧率视觉检测 | 严禁 `apt` 或改系统内核配置；不塞看板/SQLite/长时写盘任务，避免 64GB 统一内存 OOM 或降频拖慢 `slam`/`pnc`/急停 |
| **MDU**（运控安全红线） | `10.42.10.12`<br>RK3588 · 16GB · 256GB | 仅官方 `mc`、`motion_player`、`hds`、`skillpilot` | **绝对禁止部署任何二次开发程序或模型** |

---

## 二、断公网大厅语音总体架构（问答 A1 + 叫号 B2/B1 + 静音兜底 A3/B3）

> **协议背景**：AimDK `PlayTTS` 依赖公网且上限 1024 字节，无法作为江岸现场默认通道；`PlayMediaFile` 在 HDU 本机离线播放稳定且低延迟，但**若目标文件在 HDU 本地不存在，可能静默返回 `is_sucess: true`**。因此，任何离线播报前**必须确认 HDU 本机文件已落盘存在**。

### 2.1 大厅问答（`WH-B1`）— 方案 A1：按审核 `doc_id` 预置离线音频
1. **赛前批生成**：交警审核通过的知识库条目（`configs/hall_kb_approved.yaml`）在离线发版前统一批量生成 **16 kHz、16-bit、单声道 `.wav`（标准 44B 头）或 `.pcm`**，同时生成 1 条通用越界转人工音频（如 `hall_fallback_human.wav`），整体同步至 HDU `/agibot/data/var/interaction/audio/hall/`。
2. **解析优先级（`MissionOrchestrator._resolve_hall_offline_audio`）**：
   - **正常命中**：① `HallQueryResult.offline_audio_file` → ② `SiteConfig.hall_doc_audio_map[doc_id]`（仅单文档明确命中时） → ③ `OfflineSpeechAssetPort.resolve_hall_answer_audio(result)`。
   - **越界/低置信度转人工**：**严禁沿用低分文档的 `offline_audio_file`**；仅按 ① 原生转人工结果自带兜底音频 → ② `SiteConfig.hall_fallback_audio_file` → ③ `OfflineSpeechAssetPort.resolve_hall_answer_audio(fallback_result)` 解析。
3. **兜底行为**：若音频缺失导致无法离线播放，状态机按既有逻辑安全记 `AUDIO_FAIL` 并在看板完整展示文本与材料清单，绝不静默假装播报成功。

### 2.2 大厅叫号（`WH-B2`）— 方案 B2（字词单文件拼接主推）/ B1（轻量 CPU TTS 备选）
1. **统一抽象端口**：`src/contracts/ports.py` 新增可选端口 `OfflineSpeechAssetPort`，通过 `prepare_queue_call_audio(record, window_label, direction_hint, speech_text) -> str` 返回 HDU 本地已落盘的**单个音频文件名**，随后由 `SyncActionAudioExecutor.speak_only(..., offline_file=...)` **单次调用 `PlayMediaFile`**。
2. **两条可插拔实现路线（业务层与 H02 状态机零改动）**：
   - **B2 主推（极稳、0 模型依赖）**：在 HDU 侧预存固定词干（`请`、`号办理人前往`、`号窗口`、常见窗口提示语）与字符片段（`A-Z`、`0-9`），收到叫号请求后用标准库 `wave` 将对应 PCM 片段拼接为**单个临时 `.wav` 文件**并落盘到 HDU 音频目录，校验文件存在且非空后再返回文件名。
     - 严禁把多个词片段分多次发 `PlayMediaFile` RPC，否则会破坏 H02 单次播报、单 `trace_id` 结算与随时急停语义。
   - **B1 备选（自然听感、纯 CPU）**：在 HDU 或边缘机部署 `Sherpa-ONNX`（`Matcha-TTS-ZH` / `VITS-MeloTTS`，纯 CPU 占 ~2 核 / 400 MB 内存 / 0 显存），送播前将票号按字符拆隔规整（如 `A109` → `A 1 0 9`），合成单条 16kHz `.wav` 并落盘至 HDU 音频目录后返回文件名。
3. **锁外制备与 H02 并发安全**：
   - `prepare_queue_call_audio()` 必须在状态机锁外、进入派发临界区前执行，避免合成/IO 阻塞急停；
   - 若制备期间发生急停或人工接管，编排层在临界区按 `INTERRUPTED` 直接拦截，绝不下发 `PlayMediaFile` 且绝不误标 `UNCONFIRMED`；
   - HDU 临时叫号 `.wav` 目录需执行滚动清理（例如仅保留最近 50 条），避免 8 小时连续运行占满磁盘。

### 2.3 现场静音避让与异常兜底（方案 A3 / B3）
- 站点配置 `hall_service.audio_muted: true` 时（例如决赛现场机器人紧邻大厅既有广播需避让回声）：
  - 大厅问答与叫号跳过机器人出声，直接通过复核看板屏显与审计留痕完成服务；
  - 审计记录 `metadata` 显式标记 `audio_mode="muted_display_only"` 与 `muted=true`，叫号保持 `result="CALLED"` 与看板结算兼容且附注“现场静音避让，仅大屏展示”。

---

## 三、全队接口分工与交付清单（严守目录隔离）

| 成员 | 目录边界 | 需对接事项 |
| :--- | :--- | :--- |
| **任玉印（队长）** | `src/contracts/`、`src/orchestrator/`、`configs/scene_template.yaml`、`docs/architecture/` | **已完成**：新增 `HallQueryResult.offline_audio_file`、`SiteConfig.hall_audio_muted / hall_fallback_audio_file / hall_doc_audio_map`、`OfflineSpeechAssetPort`、编排离线播报链路、配置加载器与故障注入回归测试 |
| **吴鑫** | `src/adapters/` | 实现 `OfflineSpeechAssetPort`（优先落地 **B2 字词单文件拼接 + HDU 本地落盘校验 + 临时文件滚动清理**，可预留 B1 Sherpa-ONNX 后端）；在 `PlayMediaFile` 调用前校验离线文件非空/存在性，防止 HDU 静默返回 `is_sucess:true` |
| **汪佩琦** | `src/hall_service/`、`src/dashboard/` | 1. `KnowledgeDoc` 支持可选字段 `offline_audio_file` 并在 `query_approved_kb()` 透传至 `HallQueryResult.offline_audio_file`（越界兜底不透传命中文档音频）；<br>2. 看板展示 `audio_mode == "muted_display_only"` 静音屏显徽章（可选支持配置只读状态展示） |
| **简浩** | `configs/sites/`、`tests/scenarios/`、`tests/soak/`、`docs/acceptance/` | 1. 在 1F/8F 两站 YAML 补齐 `hall_service.audio_muted`、`fallback_audio_file`、`doc_audio_map` 声明式配置；<br>2. 补充离线音频注入态的 8F 问答/叫号验收与 8 小时压测回归 |
