"""跨组接口与通信协议自动化门禁包（零外部重依赖、秒级静态+实跑契约核验）。"""

from .models import CheckResult, GateReport, format_markdown_report, format_terminal_report
from .snapshot import DEFAULT_PR_OVERLAYS, SnapshotContext, prepare_snapshot

__all__ = [
    "CheckResult",
    "DEFAULT_PR_OVERLAYS",
    "GateReport",
    "SnapshotContext",
    "format_markdown_report",
    "format_terminal_report",
    "prepare_snapshot",
]
