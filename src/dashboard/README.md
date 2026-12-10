# src/dashboard · 本地复核看板与日志补传（04-02）

| 类/函数 | 说明 |
| :--- | :--- |
| `SQLiteAuditLogStore` | `AuditLogPort`：以 `event_id` 为主键幂等落盘，断网留存、复连去重补传 |
| `create_app(...)` | FastAPI 应用工厂，可注入 `MissionOrchestrator`、日志库、知识库与叫号服务 |
| `build_default_app()` | 按环境变量装配，供 `uvicorn dashboard.app:app` 直接启动 |

## 启动（只读看板模式）

在没有真机、编排器尚未完成集成时，可直接起看板看日志与知识库状态：

```powershell
$env:PYTHONPATH="src"
python -m uvicorn dashboard.app:app --host 127.0.0.1 --port 8000
```

浏览器打开 `http://127.0.0.1:8000`。此模式下 `/api/hall/query`、`/api/queue/next`、
`/api/estop` 返回 503 并提示"编排器未装配"，属于预期行为——硬件动作必须经状态机。

## 装配编排器后（真机/联调）

```python
from dashboard import SQLiteAuditLogStore
from dashboard.app import create_app
from hall_service import DualSourceQueueService, load_default_knowledge_base

app = create_app(
    orchestrator=orch,                      # 队长装配好的 MissionOrchestrator
    audit_store=SQLiteAuditLogStore("runtime/audit.db", syncer=upload_fn),
    knowledge_base=load_default_knowledge_base(),
    queue_service=DualSourceQueueService(allowed_windows=("W01", "W02")),
)
```

## 接口一览

| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| GET | `/` | 领导探班演示大屏（单页，无外链 CDN，离线可用） |
| GET | `/api/health` | 编排器/日志库/知识库/叫号服务健康度 |
| GET | `/api/site` | 站点信息与窗口列表（前端据此渲染窗口下拉） |
| GET | `/api/snapshot` | 运行快照：场景、控制权、worken、待补传数 |
| POST | `/api/hall/query` | WH-B1 问答（经状态机，含 TTS 播报） |
| POST | `/api/queue/manual` / `/api/queue/next` | WH-B2 人工录入 / 叫下一号 |
| GET | `/api/audit/recent` · POST `/api/audit/sync` | 日志查询与手动补传 |
| POST | `/api/estop` · `/api/recovery` | 急停与人工确认恢复（仅经编排器公开方法） |
| WS | `/ws/live` | 大屏实时推送（默认 2 秒一帧） |

## 约定

- **绝不直连硬件**：所有机器人动作只经 `MissionOrchestrator` 公开方法，避免绕过合规仲裁与急停联锁。
- **状态机拒绝返回 409**：急停锁定、人工接管期间的自动请求会被翻译成 409 + 中文原因，不是 500。
- **数据库不入库仓库**：`*.db` 已在 `.gitignore`，默认落在 `runtime/audit.db`。