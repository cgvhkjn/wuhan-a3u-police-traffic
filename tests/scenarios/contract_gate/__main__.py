"""支持 `python -m tests.scenarios.contract_gate` 模块入口运行。"""

from __future__ import annotations

from pathlib import Path
import sys

_SCENARIOS_DIR = str(Path(__file__).resolve().parents[1])
if _SCENARIOS_DIR not in sys.path:
    sys.path.insert(0, _SCENARIOS_DIR)

from check_cross_team_contracts import main  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(main())
