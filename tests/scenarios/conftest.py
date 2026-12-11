"""pytest 自动发现的 Scenarios 夹具定义（Issue #2｜tests/scenarios/conftest.py）。

共享常量、受控检索桩与装配函数已拆至普通模块 `tests/scenarios/helpers.py`，
避免测试或压测脚本直接 `import conftest`。
"""

from __future__ import annotations

from typing import Any

import pytest

from orchestrator import MissionOrchestrator
from tests.scenarios.helpers import SITE_1F_RAMP, SITE_8F_HALL, build_scenario_orchestrator


@pytest.fixture
def hall_orchestrator() -> tuple[MissionOrchestrator, dict[str, Any]]:
    """8 楼室内大厅模拟点位编排器夹具。"""
    return build_scenario_orchestrator(SITE_8F_HALL)


@pytest.fixture
def ramp_orchestrator() -> tuple[MissionOrchestrator, dict[str, Any]]:
    """一层门洞坡道路口模拟点位编排器夹具。"""
    return build_scenario_orchestrator(SITE_1F_RAMP)
