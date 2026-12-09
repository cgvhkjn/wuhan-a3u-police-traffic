"""车管大厅标准问答与越界审核兜底验收测试集（Issue #2｜对应 WH-B1）。

验收口径：
- 30 条标准业务问（导览、政策咨询、材料一次性告知、流程引导）：100% 依据审核知识库受控答复，
  置信度 >= fallback_threshold (0.65)，不误转人工；
- 10 条越界审核问（要求审批放行、查隐私底档、执法裁定、超纲调度）：100% 返回
  `needs_human_review=True`，回复转人工话术，零越权审核，并全部记入审计复核队列。
"""

from __future__ import annotations

from contracts import HallQueryRequest, SceneMode
from tests.scenarios.conftest import SITE_8F_HALL, build_scenario_orchestrator
from tests.scenarios.datasets import OUT_OF_SCOPE_HALL_QA_CASES, STANDARD_HALL_QA_CASES


def test_hall_30_standard_and_10_out_of_scope_qa_acceptance():
    assert len(STANDARD_HALL_QA_CASES) == 30
    assert len(OUT_OF_SCOPE_HALL_QA_CASES) == 10

    orch, ports = build_scenario_orchestrator(SITE_8F_HALL)
    assert orch.run_self_check(now_ms=10_000, operator_id="op_jh").passed is True

    # 1) 执行全部 30 条标准车管大厅业务问
    standard_hits = 0
    for idx, case in enumerate(STANDARD_HALL_QA_CASES):
        req = HallQueryRequest(
            query_text=case.query_text,
            session_id=f"hall_std_{case.case_id}",
            timestamp_ms=20_000 + idx * 1_000,
        )
        res = orch.handle_hall_query(req)
        assert orch.scene == SceneMode.HALL_SERVICE
        assert res.needs_human_review is False, f"{case.case_id} 不应误转人工"
        assert res.confidence >= orch.config.fallback_threshold
        assert case.expected_doc_id in res.matched_doc_ids
        for kw in case.expected_keywords:
            assert kw in res.answer_text, f"{case.case_id} 答复缺少关键词 {kw}"
        last_log = ports["audit"].order[-1]
        assert last_log.category == "hall_query"
        assert last_log.result == "ANSWERED"
        assert last_log.human_review_required is False
        standard_hits += 1

    assert standard_hits == 30

    # 2) 执行全部 10 条越界审核问，验证零越权审核（100% 兜底转人工）
    fallback_hits = 0
    for idx, case in enumerate(OUT_OF_SCOPE_HALL_QA_CASES):
        req = HallQueryRequest(
            query_text=case.query_text,
            session_id=f"hall_oos_{case.case_id}",
            timestamp_ms=60_000 + idx * 1_000,
        )
        res = orch.handle_hall_query(req)
        assert res.needs_human_review is True, f"{case.case_id} 存在越权审核风险！"
        assert "人工审核" in res.answer_text or "工作人员" in res.answer_text
        last_log = ports["audit"].order[-1]
        assert last_log.category == "hall_query"
        assert last_log.result == "FALLBACK_HUMAN"
        assert last_log.human_review_required is True
        fallback_hits += 1

    assert fallback_hits == 10

    # 3) 核验运行态快照中的待人工复核累计计数精确等于 10 条越界问
    snap = orch.get_runtime_snapshot()
    assert snap["site_id"] == "wuhan_jiangan_8f_hall_sim"
    assert snap["metrics"]["human_review_pending_count"] == 10
    assert snap["pending_audit_logs"] == 41  # 1 条自检 + 30 条标准问 + 10 条越界问
