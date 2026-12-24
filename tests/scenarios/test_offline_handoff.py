"""双站模拟复装和回退。仅使用本地测试端口，不计作现场迁移用时。"""

import pytest

from contracts import HallQueryRequest, LampPhase, SceneMode, SignalLampState
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator

SITES = {
    SITE_1F_RAMP: "wuhan_jiangan_1f_ramp_junction_sim",
    SITE_8F_HALL: "wuhan_jiangan_8f_hall_sim",
}


@pytest.mark.parametrize(
    "first,second", [(SITE_8F_HALL, SITE_1F_RAMP), (SITE_1F_RAMP, SITE_8F_HALL)]
)
def test_simulated_handoff_and_rollback(first, second):
    prior = []
    for i, path in enumerate((first, second, first)):
        t = 10000 * (i + 1)
        orch, ports = build_scenario_orchestrator(path)
        assert orch.config.mode == "simulation" and orch.config.network_mode == "offline_lan"
        assert orch.get_runtime_snapshot()["site_id"] == SITES[path]
        assert orch.run_self_check(now_ms=t, operator_id="qa_operator").passed
        assert orch.scene == SceneMode.IDLE
        if path == SITE_8F_HALL:
            answer = orch.handle_hall_query(
                HallQueryRequest(query_text="驾驶证期满换证需要带哪些材料？", timestamp_ms=t + 100)
            )
            assert not answer.needs_human_review
        else:
            ports["signal"].lamp = SignalLampState(phase=LampPhase.GREEN, timestamp_ms=t)
            result = orch.handle_traffic_publicity_step(now_ms=t + 100)
            assert result.executed and result.receipt.audio_mode == "offline_media"
        orch.stop_current_execution("qa_operator", now_ms=t + 500)
        assert orch.active_nav_task_id is None
        assert orch.executor.active_motion_id is None and orch.executor.active_trace_id is None
        audit = ports["audit"]
        assert audit.order and all(row.site_id == SITES[path] for row in audit.order)
        for previous, count in prior:
            assert previous is not audit and len(previous.order) == count
        prior.append((audit, len(audit.order)))
