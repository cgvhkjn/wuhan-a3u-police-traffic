# 联合回归的两套测试来源

适用于跨组待合入阶段。沿用 [快照映射](../../tests/scenarios/contract_gate/snapshot.py) 的 main、四组业务目录和 QA 目录。只有显式调用 [prepare_regression_pair](../../tests/scenarios/contract_gate/regression_pair.py) 才生成两套快照，常规 `--joint-prs` 和 C01–C14 判据保持不变。

| 快照 | 单元与故障注入测试来源 | 用途 |
|---|---|---|
| baseline | main 的 `tests/unit` 与 `tests/fault_injection` | 按旧节点复现失败、保留兼容性要求 |
| paired | 同一份源码，另纳入各 PR 相对共同祖先新增或修改的测试文件 | 识别配套测试变更及新增覆盖，核对未解决项 |

两组分别留证。禁止把 paired 的通过覆盖 baseline 的失败。同名用例可能改变了输入、期望值或分支，须核对 diff，特别是 ESTOP、人工恢复、模拟音频、导航重发、站点校验和知识库审查。所有结果均为离线测试。

## 操作

在门禁工作树根目录，使用已安装项目开发依赖的 Python 3.12。将 `QA_REF` 设为要复核的 QA 提交，先验证 Git 引用与各方实际版本。示例使用已提交的 QA 内容。如要复核本地待交付文件，先记录清单和哈希，在两份临时快照中叠加同一份已核对的 QA 文件，限定在四个 QA 目录内。不要将工作树直接当成联合快照。

```python
import json
import os
import subprocess
import sys
import tempfile
from dataclasses import asdict
from pathlib import Path

from tests.scenarios.contract_gate.regression_pair import prepare_regression_pair

out = Path(tempfile.mkdtemp(prefix="qa_pair_results_"))
print(out)
codes = []
with prepare_regression_pair(Path.cwd(), qa_ref=os.environ["QA_REF"]) as pair:
    for name, snap in zip(("baseline", "paired"), pair, strict=True):
        cmd = [sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q",
               "--tb=short", "--junitxml", str(out / f"{name}.xml")]
        with (out / f"{name}.log").open("wb") as log:
            code = subprocess.run(cmd, cwd=snap.root, stdout=log, stderr=subprocess.STDOUT).returncode
        codes.append(code)
        record = {"sources": [asdict(s) for s in snap.sources], "cmd": cmd, "exit": code}
        (out / f"{name}.json").write_text(json.dumps(record, indent=2), encoding="utf-8")
raise SystemExit(max(codes))
```

## 判读

- 每个 PR 仅按实际变更文件取测试，不整目录覆盖。删除、非普通文件、超范围文件、多方改到相同路径或无法判定共同祖先均阻塞自动组合。核对来源，不能静默丢弃冲突。配套快照清单会列出每个附加文件及其来源提交。
- 先按完整 pytest 节点 ID 核查两组收集、缺失、重复、跳过、错误和退出码。新增用例单列。旧节点消失或改名须人工核对映射，不能记为已修复。退出码仅代表 pytest 执行结果。
- 对原失败节点分别回放两组。仅 paired 通过时，对照输入、前置条件和断言，交给相应模块负责人确认。两组都失败时记录首个不符点及触发它的前置条件。涉及保护动作时先核实停机、审计和恢复凭据，禁止为兼容旧期望解除保护。
- 另跑原验收专项和跨组门禁，按各自清单签核。任一组仍有失败、未解释的跳过或缺失证据时不得签署整体验收。
