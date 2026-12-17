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
- **越界即转人工**：审批裁量、处罚免除、身份核验、内部系统类问题直接 `needs_human_review=True`。
  低置信度与多事项歧义只返回转人工提示。仅在明确命中需人工核验的已审事项时附已审清单。
- **TTS 字节上限**：答复在出口处按 UTF-8 截断到 1000 字节以内（AimDK `PlayTTS` 限 1024）。
- **叫号不承载个人信息**：票号/窗口号只允许字母数字与 `-`、`_`，票号达到 11 个数字即拒绝。
  操作员只填工作代号，接口提供的操作员字段不进入记录。
- **授权接口地址**：仅支持有效的 HTTP/HTTPS 地址，且不接受内嵌用户名和密码。
- **接口故障不阻塞作业**：授权接口超时或返回脏数据时自动降级到人工队列，原因记录在 `last_error`。

### 编排层调用与叫号结算

使用同一个队列实例，在 `with queue.track_attempt() as attempt:` 中执行一次同步叫号。
普通取号使用 `fetch_next_call()`，直传票使用 `claim_manual_call(manual_call)`，返回空时结束该次叫号。
成功写入本次 `CALLED` 审计后调用 `finish_attempt(attempt, retry_reason=None)`。
本次已落库回执为 `AUDIO_FAIL` 或已确定中断时，按对应原因结算。缺少已落库回执时，由最外层退出保留为 `UNCONFIRMED`，等待人工核对后重试。
已受理播报后发生中断时，编排层用 `UNCONFIRMED` 结算，让看板保留现场核对和人工结案入口。发出播报前发生的中断使用 `INTERRUPTED`。
看板发起的调用和编排器内部的嵌套跟踪共享同一票据。

## 知识库维护

`data/approved_kb.yaml` 标有 `demo_only: true`。无参调用 `load_default_knowledge_base()`
只用于演示与单测。正式装配请用 `load_default_knowledge_base("/path/to/approved")`。
将业务部门审核通过的条目放到独立目录，补齐审核人和 `YYYY-MM-DD` 日期，把各条目的 `status` 置为 `approved`。
用 `site_ids` 标记适用的 `SiteConfig.site_id`，确认各站通用的条目可填 `["*"]`。
为现场编排装配知识库时传入 `site_id=config.site_id`。指定站点后，未声明适用范围和仅适用于其他站点的正式条目不会参与检索。
同一知识库的 `doc_id` 必须唯一。已审核条目可填写 `offline_audio_file`（如 `hall/renew.wav`），
明确命中时交给编排层播放。低置信度、歧义和越界转人工使用编排层配置的兜底音频。
缺少有效审核记录与仍标待审的口径不会入索引。
没有正式条目时统一转人工。
`answer` 建议 ≤120 字，与 `checklist`、`window_hint` 合计控制在 1000 字节内。

## 离线向量检索

在连网准备机预装 `sentence-transformers`、`faiss-cpu`，准备完整的本地
[BGE-small-zh-v1.5](https://huggingface.co/BAAI/bge-small-zh-v1.5) 模型目录（含 safetensors 权重），
联机准备完成后把依赖和模型复制至现场机器。生产装配示例：

```python
kb = load_default_knowledge_base(
    "/path/to/approved", model_dir="/path/to/bge-small-zh"
)
```

模型从本地目录加载，向量在 FAISS 内存索引中做余弦检索，与 BM25 分数融合。
语义索引分别编码标题和标准问法，同一条目取最佳相似度。融合分未达标时，独立语义候选须同时达到
最低相似度 0.70、站点置信度阈值和领先次候选至少 0.06 的要求；个案审核和模糊问题仍转人工。
当前阈值使用演示知识库内的同义、歧义和非业务问法验证，接入正式库后需按现场题集校准。
未配置模型目录时可用纯 BM25。看板默认应用对应 `HALL_KB_DIR` 和 `HALL_BGE_MODEL_DIR`。
服务应使用一个应用进程，按本入口初始化本地模型及索引。验收时设 `HALL_TEST_BGE_DIR` 指向模型目录；
测试会在独立进程禁用网络连接，检查样例命中和人工兜底。
