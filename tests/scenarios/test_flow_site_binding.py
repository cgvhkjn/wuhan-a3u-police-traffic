"""P2-4 / P2-6：从站点加载器走到真实感知服务和模拟配时建议。"""

import re
import time

import pytest
import yaml

from perception import Detection, Frame, MockDetector, PerceptionService, load_scene_config
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator

JUNCTION = "jiangan_sim_t_junction_01"


def _service(site, now):
    detector = MockDetector([Detection("person", (10, 20, 30, 40), 0.95)])
    service = PerceptionService(load_scene_config(site), detector=detector)
    service.process_frame(Frame(timestamp_ms=now))
    assert service.health_check() and service.flow.pedestrian_count == 1
    return service


def _advise(service, target, now):
    orch, ports = build_scenario_orchestrator(
        SITE_1F_RAMP, port_overrides={"perception": service, "timing": service}
    )
    assert orch.run_self_check(now, "qa").passed
    rec = orch.handle_traffic_timing_step(target, "08:00-09:00", now)
    assert rec.simulation_only and ports["audit"].order[-1].human_review_required
    return rec


@pytest.mark.parametrize(
    "source,target,allowed",
    [
        (SITE_1F_RAMP, JUNCTION, True),
        (SITE_8F_HALL, JUNCTION, False),
        (SITE_1F_RAMP, "outside_qa_99", False),
    ],
    ids=["correct-1f", "8f-camera-on-1f", "unknown-junction"],
)
def test_flow_requires_independent_source(source, target, allowed):
    now = int(time.time() * 1000)
    rec = _advise(_service(source, now), target, now)
    if allowed:
        assert rec.intersection_id == target and rec.recommended_plan_id != "NO_VALID_DATA"
    else:
        assert rec.recommended_plan_id == "NO_VALID_DATA"
        assert rec.estimated_queue_reduction_pct == 0


def test_switch_cannot_relabel_buffered_hall_frame():
    # 换站时仍误用旧实例。旧帧本身新鲜，必须靠来源约束拦截。
    now = int(time.time() * 1000)
    old = _service(SITE_8F_HALL, now)
    hall, _ = build_scenario_orchestrator(
        SITE_8F_HALL, port_overrides={"perception": old, "timing": old}
    )
    assert hall.run_self_check(now, "qa").passed
    hall.stop_current_execution("qa", now)
    carried = _advise(old, JUNCTION, now + 1)
    fresh = _advise(_service(SITE_1F_RAMP, now), JUNCTION, now + 2)
    assert fresh.recommended_plan_id != "NO_VALID_DATA"
    assert carried.recommended_plan_id == "NO_VALID_DATA"


@pytest.mark.parametrize("site", [SITE_1F_RAMP, SITE_8F_HALL], ids=["1f", "8f"])
def test_wrong_way_distance_agrees_with_validation_message(site, tmp_path):
    # 允许团队选择“零合法”或“仅正数”，但拒绝提示与实际行为矛盾。
    path = tmp_path / "site.yaml"
    config = yaml.safe_load(site.read_text(encoding="utf-8"))
    key = "wrong_way_min_distance_px"

    def read(value):
        config["perception"][key] = value
        path.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")
        return load_scene_config(path).wrong_way_min_distance_px

    assert load_scene_config(site).wrong_way_min_distance_px == 15.0
    assert read(0.01) == 0.01
    with pytest.raises(ValueError, match=key) as error:
        read(-1)
    message = str(error.value)
    if re.search(r">\s*0|(?<!不)大于\s*[零0]", message):
        with pytest.raises(ValueError, match=key):
            read(0)
    else:
        assert re.search(r">=\s*0|≥\s*0|非负|不小于|大于等于", message), message
        assert read(0) == 0
