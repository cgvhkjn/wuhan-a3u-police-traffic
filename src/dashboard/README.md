# src/dashboard · 本地复核看板与日志补传（04-02）

| 类/函数 | 说明 |
| :--- | :--- |
| `SQLiteAuditLogStore` | `AuditLogPort`：以 `event_id` 为主键幂等落盘，断网留存、复连去重补传 |
| `create_app(...)` | FastAPI 应用工厂，可注入 `MissionOrchestrator`、日志库、知识库与叫号服务 |
| `build_default_app()` | 按环境变量装配，供 Uvicorn 以工厂模式启动 |

## 启动（只读看板模式）

在没有真机、编排器尚未完成集成时，可直接起看板看日志与知识库状态：

```powershell
$env:PYTHONPATH="src"
python -m uvicorn dashboard.app:build_default_app --factory --host 127.0.0.1 --port 8000
```

浏览器打开 `http://127.0.0.1:8000`。此模式下 `/api/hall/query`、`/api/queue/next`、
`/api/estop` 返回 503 并提示"编排器未装配"，属于预期行为——硬件动作必须经状态机。

## 无真机演示

在仓库根目录启动。默认单独使用 `runtime/demo-audit.db`。

```sh
HALL_DASHBOARD_DEMO=1 PYTHONPATH=src python -m uvicorn dashboard.app:build_default_app --factory --host 127.0.0.1
```

1. 试一条业务问答，再试一条要求个案审批的问题，观察转人工。
2. 录入样例票号 `A012`，选择一个窗口并叫下一号。
3. 输入模拟路口和时段 `09:30-16:30`，观察推荐理由、模拟相位与复核记录。
4. 标记已查看，刷新后确认复核项已移出待办、确认事件仍可在日志中查到。
5. 发送模拟急停请求，确认叫号被拒绝，核对当前事件后先复位模拟急停，再具名人工确认恢复。

演示只使用合成画面、示例政策和模拟设备。模拟播报只记录派发状态。这一模式没有声音输出。

## 装配编排器与看板（真机/联调）

使用队长提供的站点配置、审核动作与设备端口。应用工厂会把看板的审计库和叫号队列传给编排器。

```python
from dashboard import SQLiteAuditLogStore
from dashboard.app import create_app
from hall_service import DualSourceQueueService, load_default_knowledge_base

audit_store = SQLiteAuditLogStore("runtime/audit.db", syncer=upload_fn)
queue_service = DualSourceQueueService(allowed_windows=[w.window_id for w in config.windows])
kb = load_default_knowledge_base(approved_kb_dir)

app = create_app(
    orchestrator_options={
        "config": config,
        "approved_actions": approved_actions,
        "motion_port": motion_port,
        "audio_port": audio_port,
        "nav_port": nav_port,
        "safety_port": safety_port,
        "signal_port": signal_port,
        "hall_kb_port": kb,
        "perception_port": perception_port,
        "timing_advisor_port": timing_advisor_port,
        "offline_timing_plans": plans,
        # hardware 模式需注入现场可信的服务端恢复鉴权器。
        "recovery_authenticator": recovery_authenticator,
    },
    audit_store=audit_store,
    knowledge_base=kb,
    queue_service=queue_service,
    timing_plans=tuple(plans),
    frame_path="runtime/authorized-preview.jpg",
    operator_credentials=(operator_id, operator_password),
)
```

`orchestrator_options` 中若传入 `audit_port` 或 `queue_port`，工厂会在应用启动前检查它们与看板的实例是否相同。
传入两个实例时，即使它们指向同一个数据库文件，也会报装配错误。已有编排器的调用通过 `orchestrator=` 注入，由调用方负责传入原来的端口实例。
在 V2.3 硬件契约中，可显式提供可信的 `recovery_authenticator`。若由看板工厂构造硬件编排器，
且配置了工作人员认证但未提供独立鉴权器，工厂会桥接认证后的身份与当前恢复事件，签发仅能消费一次的服务端凭据。

`frame_path` 可省略。填入后，由经过现场授权的本地画面生产端原子更新该 JPEG/PNG 文件，
可由生产端一并绘制匿名识别框。大屏定时读取同一个文件，超过 10 秒未更新会隐藏旧画面。
只读默认应用也可用 `DASHBOARD_FRAME_PATH` 指向该画面。
`upload_fn` 应在有限超时内返回，并在接收端按 `event_id` 去重，整批确认持久化后才返回 `True`。
已注入上传函数时，服务默认每 5 秒重试待传批次。设 `sync_interval_s=0` 可只手动补传。
请用一个服务进程运行。网络中断、确认丢失或进程重启后会重发未确认批次，接收端通过事件 ID 保证只落一次账。

默认应用用 `HALL_KB_DIR` 加载业务部门审核后的知识库目录。为每条正式文档声明 `site_ids`，
明确适用于所有站点的条目使用 `["*"]`。看板按编排器的当前站点查询，缺少适用条目时转人工。
直接装配编排器时，把同一站点的 `config.site_id` 传给 `load_default_knowledge_base(..., site_id=config.site_id)`。
本地验收可显式设置 `HALL_DEMO_KB=1` 查看示例库加载状态。

没有操作员凭据时只接受回环地址。局域网联调使用可信 HTTPS 和操作员代号、口令，
默认应用可通过运行时环境变量 `DASHBOARD_OPERATOR_ID`、`DASHBOARD_PASSWORD` 注入。
如果由反向代理终结 TLS，只信任该代理转发的协议和地址。软件急停接口回显的是设备对命令的接收状态，
现场须以设备原生急停状态为准。
急停使用独立于普通 HTTP 工作线程的执行通道。编排器负责锁定状态和废弃在途结果，
看板不会持有跨越叫号或知识库检索的共享锁。

## 接口一览

| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| GET | `/` | 领导探班演示大屏（单页，无外链 CDN，离线可用） |
| GET | `/api/health` | 编排器/日志库/知识库/叫号服务健康度 |
| GET | `/api/site` | 站点信息与窗口列表（前端据此渲染窗口下拉） |
| GET | `/api/snapshot` | 运行快照含场景、控制权、worken、待补传数与按 SQLite 确认状态统计的待复核数 |
| GET | `/api/monitor/frame` | 授权的本地画面，未接入时返回 404 |
| POST | `/api/monitor/timing` | 通过编排器获取离线配时建议，并在浏览器循环演示模拟相位 |
| POST | `/api/hall/query` | WH-B1 问答（经状态机，含 TTS 播报） |
| POST | `/api/queue/manual` / `/api/queue/next` | WH-B2 人工录入 / 叫下一号 |
| GET | `/api/queue/status` | 双源状态及待工作人员核对的票据 |
| POST | `/api/queue/retry/{ticket_no}` | 确认该轮未完成播报后重试，提交最新待核对票的 `round_id` |
| POST | `/api/queue/resolve/{ticket_no}` | 确认该轮已在现场播报后结案，提交最新待核对票的 `round_id` |
| GET | `/api/audit/recent` · POST `/api/audit/sync` | 日志查询与手动补传 |
| POST | `/api/audit/review/{event_id}/ack` | 记录工作人员已查看；重复提交返回已确认 |
| POST | `/api/estop` · `/api/recovery` | 急停与人工确认恢复（仅经编排器公开方法） |
| POST | `/api/demo/reset-estop` | 仅离线演示，提交当前事件号并复位模拟设备急停 |
| WS | `/ws/live` | 大屏实时推送（默认 2 秒一帧） |

## 约定

- **绝不直连硬件**：所有机器人动作只经 `MissionOrchestrator` 公开方法，避免绕过合规仲裁与急停联锁。
- **状态机拒绝返回 409**：急停锁定、人工接管期间的自动请求会被翻译成 409 + 中文原因，不是 500。
- **数据库不入库仓库**：`*.db` 已在 `.gitignore`，默认落在 `runtime/audit.db`。
- **审计自由文本脱敏**：车牌、身份证号和手机号在写入、读取及补传时掩码。咨询原文不进入新记录，
  旧记录读取时也会隐藏；旧数据库文件中的原始数据未就地改写。
- **叫号回执**：看板从同一次同步编排调用取得已落库的审计回执。`taken` 表示取得票据，
  `called` 表示叫号已完成，`audio_accepted` 为真表示播报已受理。静音模式的叫号显示「仅屏显」，
  `audio_mode` 为 `muted_display_only`，`audio_accepted` 为空。
  失败、中断或回执缺失的票进入当前进程的待核对列表。工作人员核对后一并提交票号和列表中的轮次，
  列表已换轮时返回 409 并提示刷新。成功票在去重窗口内不会重复播报。
  播报状态未确认的票可由工作人员在现场确认已播报后结案。结案先写审计，再移出票据并计入已叫去重，全程不触发播报。
  组装看板和编排器时须使用同一实例的 `DualSourceQueueService` 与 `SQLiteAuditLogStore`。
  叫号认领和待核对轮次按站点保存在 SQLite。重启或切回同一站点时复用该站数据库，
  看板恢复原轮次和已落库的回执引用。播报结果未核实的票仍需人工确认。
  升级时，能从旧审计识别的未确认票会恢复到本站；如果旧审计没有轮次，工作人员需刷新并按新轮次核对。

## 合入与现场验收

- 使用含 FastAPI、HTTPX、Pytest 的测试环境跑 `python -m pytest -v`。若需验证真实向量检索，
  额外安装知识库的模型依赖并设置 `HALL_TEST_BGE_DIR`。只安装核心依赖的 CI 会跳过看板测试。
- 将业务部门审核过的知识库、验收题集、授权叫号接口和补传接收端接入后，
  用目标设备实测断网问答、人工叫号、复连补传、授权画面实时更新和主持人操作流程。
- 与编排及适配负责人联合验证无公网的问答/叫号实际出声、操作中的急停抢占以及设备复位。
  本地可点击和模拟测试通过仅证明软件接线正常。
