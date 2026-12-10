# src/hall_service · 大厅业务服务（WH-B1 / WH-B2）

两个契约实现，接口定义见 `src/contracts/ports.py`：

| 类 | 契约 | 说明 |
| :--- | :--- | :--- |
| `ApprovedKnowledgeBase` | `HallKnowledgePort` | 审核知识库受控检索（BM25，可选 BGE/FAISS 混合） |
| `DualSourceQueueService` | `QueueCallPort` | 授权测试接口 + 人工录入双源叫号 |

## 快速装配

```python
from hall_service import ApprovedKnowledgeBase, DualSourceQueueService, load_default_knowledge_base

kb = load_default_knowledge_base()                       # 读取 src/hall_service/data/*.yaml
kb = ApprovedKnowledgeBase.from_yaml_dir("path/to/kb")   # 换成业务部门审核后的正式库
kb = ApprovedKnowledgeBase(docs, embedder=my_bge_embed)  # 注入向量模型即切换混合检索

queue = DualSourceQueueService(
    api_url="http://127.0.0.1:9000/next-call",           # 无接口时留空，只走人工通道
    allowed_windows=("W01", "W02"),                       # 与 configs/scene_template.yaml 对齐
)
```

## 行为约定

- **只答有据可依**：`status != approved` 的条目不建索引，机器人不会据此作答。
- **越界即转人工**：审批裁量、处罚免除、身份核验、内部系统类问题直接 `needs_human_review=True`，
  并给出 `fallback_reason`；置信度 ≥0.35 时仍返回材料清单，避免群众白跑。
- **TTS 字节上限**：答复在出口处按 UTF-8 截断到 1000 字节以内（AimDK `PlayTTS` 限 1024）。
- **叫号不承载个人信息**：票号/窗口号只允许字母数字与 `-`、`_`，录入中文姓名会直接拒绝。
- **接口故障不阻塞作业**：授权接口超时或返回脏数据时自动降级到人工队列，原因记录在 `last_error`。

## 知识库维护

`data/approved_kb.yaml` 为演示用示例口径（`approved_by` 标注为待业务部门审核）。
正式上场前请把 30 条标准问 + 10 条越界问对应的条目补齐审核人、日期，并把 `status` 置为 `approved`。
`answer` 建议 ≤120 字，与 `checklist`、`window_hint` 合计控制在 1000 字节内。