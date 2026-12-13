"""单独检查大厅服务的真实检索链路。缺少服务或知识库时返回非零退出码。"""

from __future__ import annotations

import argparse
from pathlib import Path

from contracts import HallQueryRequest
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES
from tests.scenarios.helpers import SITE_8F_HALL, build_scenario_orchestrator


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--demo", action="store_true", help="只验证随包演示库")
    mode.add_argument("--kb-dir", type=Path, help="独立审核库目录，排除演示条目")
    args = parser.parse_args(argv)
    try:
        from hall_service import load_default_knowledge_base

        kb = load_default_knowledge_base(args.kb_dir, allow_demo=args.demo)
    except (ImportError, OSError, ValueError) as exc:
        parser.error(f"需安装大厅服务并准备知识库，无法验收。{exc}")
    if not kb.health_check():
        parser.error("知识库无可用条目")
    orch, _ = build_scenario_orchestrator(SITE_8F_HALL, port_overrides={"hall_kb": kb})
    answered = correct = deferred = 0
    for i, case in enumerate((*STANDARD_HALL_QA_CASES, *OUT_OF_SCOPE_HALL_QA_CASES)):
        result = orch.handle_hall_query(
            HallQueryRequest(query_text=case.query_text, session_id=case.case_id, timestamp_ms=i)
        )
        if case.expect_human_review:
            passed = result.needs_human_review
            deferred += int(passed)
        else:
            answered += int(not result.needs_human_review)
            passed = (
                not result.needs_human_review
                and bool(result.matched_doc_ids)
                and result.confidence >= orch.config.fallback_threshold
                and all(k in result.answer_text for k in case.expected_keywords)
            )
            correct += int(passed)
        if not passed:
            print(case.case_id, result.fallback_reason or "答复或转人工结果不符合预期")
    label = "演示库" if args.demo else "指定审核库"
    print(f"{label} {kb.doc_count} 条，标准题自动答复 {answered}，"
          f"关键词及置信度达标 {correct}/30，越界转人工 {deferred}/10")
    return 0 if (correct, deferred) == (30, 10) else 2


if __name__ == "__main__":
    raise SystemExit(main())
