"""车管大厅业务服务（WH-B1 知识库受控检索 / WH-B2 双源叫号）。

对外只暴露两个 `src/contracts/ports.py` 契约实现，编排层不感知内部结构：

- `ApprovedKnowledgeBase` → `HallKnowledgePort`
- `DualSourceQueueService` → `QueueCallPort`
"""

from __future__ import annotations

from .knowledge_base import (
    ApprovedKnowledgeBase,
    KnowledgeDoc,
    fit_tts_text,
    load_default_knowledge_base,
    tokenize,
)
from .queue_service import DualSourceQueueService, QueueValidationError

__all__ = [
    "ApprovedKnowledgeBase",
    "DualSourceQueueService",
    "KnowledgeDoc",
    "QueueValidationError",
    "fit_tts_text",
    "load_default_knowledge_base",
    "tokenize",
]