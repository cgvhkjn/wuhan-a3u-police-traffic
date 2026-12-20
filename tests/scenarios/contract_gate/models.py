"""门禁检查结果数据模型与终端/Markdown 报告格式化器。"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field

from .snapshot import Source


@dataclass(frozen=True)
class CheckResult:
    """单项跨组契约检查结果。"""

    check_id: str
    severity: str  # "P0" | "P1" | "P2"
    boundary: str
    owners: tuple[str, ...]
    title: str
    passed: bool
    detail: str
    files: tuple[str, ...] = ()
    exception_status: str = ""
    expected: str = ""

    def __post_init__(self) -> None:
        status = self.status
        if status not in {"PASS", "FAIL", "BLOCKED", "ERROR", "NOT_RUN"} or (
            self.passed is not (status == "PASS")
        ):
            raise ValueError("门禁状态与布尔判定不一致")

    @property
    def status(self) -> str:
        return self.exception_status or ("PASS" if self.passed else "FAIL")

    @property
    def reason(self) -> str:
        return "" if self.passed else self.detail


EXPECTED_IDS = tuple(f"C{i:02d}" for i in range(1, 15))


@dataclass
class GateReport:
    """门禁全量运行汇总。"""

    target_label: str
    elapsed_ms: float
    results: list[CheckResult] = field(default_factory=list)

    source_commits: tuple[Source, ...] = ()
    environment: dict[str, str] = field(default_factory=dict)

    @property
    def passed(self) -> bool:
        ids = sorted(r.check_id for r in self.results)
        return tuple(ids) == EXPECTED_IDS and all(r.passed is True for r in self.results)

    @property
    def failed_results(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed]

    @property
    def p0_failed_count(self) -> int:
        return sum(1 for r in self.results if (not r.passed) and r.severity == "P0")

    def to_json(self) -> str:
        data = asdict(self)
        data.update(passed=self.passed, p0_blockers=self.p0_failed_count)
        for item, result in zip(data["results"], self.results):
            item.pop("exception_status")
            item.update(
                status=result.status,
                actual=result.detail,
                evidence=result.files,
                blocking_reason=result.reason,
            )
        return json.dumps(data, ensure_ascii=False, indent=2)


def _provenance(report: GateReport) -> list[str]:
    lines = [f"- {s.ref} @ {s.sha} ({', '.join(s.paths) or '基线'})" for s in report.source_commits]
    if report.environment:
        lines.append("- " + " / ".join(f"{k}={v}" for k, v in report.environment.items()))
    return lines


def format_terminal_report(report: GateReport) -> str:
    """生成适合终端直接查看及复制发群的紧凑红绿灯报告。"""
    total = len(report.results)
    passed_cnt = sum(1 for r in report.results if r.passed)
    failed_cnt = total - passed_cnt
    verdict = (
        "PASS (允许进入测试联调)" if report.passed else "BLOCKED (跨组契约未对齐，退回开发整改)"
    )

    lines = [
        "=" * 86,
        f"武汉赛题3 跨组接口与协议准入门禁 | {verdict}",
        f"检查目标: {report.target_label}",
        *_provenance(report),
        f"耗时: {report.elapsed_ms:.0f} ms | 总计: {total} 项 | 通过: {passed_cnt} | 未通过: {failed_cnt} (其中 P0 阻断: {report.p0_failed_count})",
        "=" * 86,
    ]
    for r in report.results:
        icon = f"[{r.status}]"
        owners = "/".join(r.owners)
        lines.append(f"{icon} [{r.check_id}][{r.severity}] ({owners}) {r.title}")
        if not r.passed:
            lines.append(f"       原因: {r.detail}")
            if r.files:
                lines.append(f"       位置: {', '.join(r.files)}")

    if report.failed_results:
        lines.append("-" * 86)
        lines.append("按责任人汇总待办：")
        by_owner: dict[str, list[str]] = {}
        for r in report.failed_results:
            for owner in r.owners:
                by_owner.setdefault(owner, []).append(f"{r.check_id}({r.severity})")
        for owner, items in by_owner.items():
            lines.append(f"  - {owner}: {', '.join(items)}")
    lines.append("=" * 86)
    return "\n".join(lines)


def format_markdown_report(report: GateReport) -> str:
    """生成可直接粘贴至 GitHub PR / Issue 评论区的 Markdown 表格。"""
    total = len(report.results)
    failed_cnt = len(report.failed_results)
    badge = (
        "✅ PASS"
        if report.passed
        else f"❌ BLOCKED（{failed_cnt}/{total} 项未通过，P0={report.p0_failed_count}）"
    )
    lines = [
        f"### 跨组接口契约自动化门禁结果：{badge}",
        f"- **核验基线**：`{report.target_label}`（耗时 `{report.elapsed_ms:.0f} ms`）",
        "",
        *_provenance(report),
        "",
        "| 编号 | 级别 | 状态 | 责任方 | 契约检查项 | 核验结论 / 失败原因 |",
        "| :--- | :--- | :--- | :--- | :--- | :--- |",
    ]
    for r in report.results:
        st = "PASS" if r.passed else f"**{r.status}**"
        owners = "、".join(r.owners)
        detail = r.detail.replace("|", "\\|").replace("\n", " ")
        if r.files:
            detail += " · " + ", ".join(r.files)
        lines.append(
            f"| `{r.check_id}` | `{r.severity}` | {st} | {owners} | {r.title} | {detail} |"
        )
    return "\n".join(lines)
