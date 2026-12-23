# M1 联合验收清单

本批对应[任务 05](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/issues/5#issuecomment-7806677798)及[五方试合通报](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/issues/5#issuecomment-7839566869)。当前为集成前离线准备。所有最终结果栏待填写，不能据此放行真机。

| 材料 | 记录方式 |
|---|---|
| [32 项复验台账](matrix_32.csv) | P0 七项、P1 十七项、P2 八项。准备期证据与最终实测分列，关联 PR 供定位，最终按原反例与正常对照复验 |
| [历史 510 个专项节点](cases_510.csv) | 历史 247 个用例保留短号。按节点精确匹配 JUnit，识别改名、漏收集、失败和跳过。一个节点可关联多个议题 |
| [225 种停机交错](stop_225.csv) | 是 510 个节点的子集。逐一确认目标通道已被阻塞，检查释放前、释放后及补停结果 |
| [80 笔模拟叫号计划](queue_80.csv) | 1F 两窗、8F 三窗，每站每源 20 笔。首轮 10 笔包含在内。模拟票转现场批次时重新编号 |
| [84 项素材候选](assets_84.csv) | 正式库、站点映射、授权文案和音频未齐，不可据此当作已审批或已实听 |
| [迁移、录像与验收记录](field_record.md) | 另存至本次证据目录。填写实际版本、执行人代号、结果与受控证据位置。原始记录不提交仓库 |

## 运行范围

从项目根目录执行。先准备 Python 3.12、项目开发依赖、FastAPI 与 httpx。#29 的基础提交早于跨组接口变更。原有测试继续默认收集，新增 35 个联合用例按下方命令显式运行。只跑默认 CI 会遗漏这三个文件。不要把未装配契约的单分支结果当作五方验收结果。

```powershell
python -m pytest -q -ra --tb=short tests/scenarios/check_audit_recovery.py tests/scenarios/check_dual_site_queue.py tests/soak/check_compensation_shutdown.py
```

- [审计冷读及事务](../../../tests/scenarios/check_audit_recovery.py)共 30 项。需要可信站点、共享 SQLite 及审计关联表。父进程从预设配置传入冷读站点。缺绑定或异站只可得到空列表，复核返回 404 且全库不变。与原审计 20 项合计 50 项。
- [双源叫号](../../../tests/scenarios/check_dual_site_queue.py)共 4 组。内存队列和 HDU 请求处理器逐笔核对窗口原文、站点、用途、请求编号、文件及实际追踪号。未连接外部叫号服务或扬声器。
- [补偿失败后停机](../../../tests/soak/check_compensation_shutdown.py)共 1 项。首次复位明确失败且无音频追踪号，必须保留动作 ID 和 STOP_INCOMPLETE。中断时 HAL 停音异常也必须点名复位和撤航，不得报全部停止。
- [长稳中断](../../../tests/soak/test_soak_8h.py)中的原 critical2 用例默认收集。按回执契约分别验证旧版末笔动作复位和新版逐笔补偿，两个路径都要求退出复位恰好一次。新版另有上述补偿失败强制对照。

[完整专项命令](../seven_regression_checks.md)历史基线为原六文件 474 项、上述 35 项和 critical2，共 510 项。停机矩阵、叫号票数和全仓重叠项不得重复计数。历史短号按 S 停机、H 告警、O 离线、F 来源、G 工时、A 审计分组。旧版清单中的 28 个审计增量已迁至独立联合文件，原 20 项仍在原文件。

## 当前专项分母与核对方法

当前固定分母为 **515 个唯一节点**，含原六文件 479 项、35 项显式联合用例和 1 项 critical2。历史 510 项 CSV 原样保留。第一批增量 `30b5dba` 两项均在 `tests/soak/test_alarm_clock.py`，独立核对新 H1 和硬件锁清除后的人工恢复。

- `test_supervisor_handles_new_h1_without_recovery_request`
- `test_hardware_lock_requires_confirmed_recovery_after_clear`

第二批增量 `cd688b4` 为 `test_offline_admission.py::test_kb_without_local_review_blocks_hardware` 的三个固定参数。逐条核对 `missing-date` 清空审核日期、`missing-reviewer` 清空审核人、`other-site` 仅授权 8F，三者均要求 1F 本站有效记录为零、仅正式库准入失败、禁止启动与派发。禁止运行时自动纳入新节点。收集一致与执行通过分开记录。

在本次检出或隔离副本根目录运行[台账检查器](../../../tests/scenarios/check_acceptance_inventory.py)。先核对收集，再对同批专项 JUnit。用全新证据目录，记录代码和检查器 SHA、未提交差异、依赖、时间、原始命令及文件哈希。不要复用上次 XML。

```powershell
$evidence = Join-Path ([IO.Path]::GetTempPath()) ("a3u-inventory-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $evidence | Out-Null
$checker = 'tests/scenarios/check_acceptance_inventory.py'
python $checker | Out-File "$evidence/collection.json" -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw '收集或台账异常，核实差异' }
$cases = (Get-Content "$evidence/collection.json" -Raw -Encoding utf8 | ConvertFrom-Json).targets
python -m pytest -q -rfs --tb=short --junitxml "$evidence/special.xml" @cases
$specialExit = $LASTEXITCODE
python $checker --junit "$evidence/special.xml" --pytest-exit $specialExit | Out-File "$evidence/inventory.json" -Encoding utf8
$inventoryExit = $LASTEXITCODE
python -m pytest -q -rfs --tb=short --junitxml "$evidence/full.xml"
$fullExit = $LASTEXITCODE
if ($specialExit -or $inventoryExit -or $fullExit) { throw '有未通过项，请核对三份结果' }
```

仅收集时 `execution=NOT_RUN`，退出 0 只表示清单一致。核对专项时须检查退出码、原始 JUnit 和每项结果。漏收、改名、额外节点、重复、失败、错误、跳过及非零退出均阻断。改名按缺失和新增成对核实，禁止模糊匹配或自动更新基线。短号可对应多个参数，以完整节点为准。停机 225 项只计一次，另验通道与回执。32 项风险、80 笔票据、84 项素材仅核清单结构，各自实测另签。全仓与专项不可相加，跳过须另查原因。

## 联合复验另跑双站录音与复核

[双站录音专项](../../../tests/scenarios/check_hall_audio_review.py) 单独记录 10 项，不计入 515，也不会由默认 pytest 自动收集。联合副本必须具备 #42 的回执接口。使用上述新建的证据目录，保留同一版本与未提交差异记录。独立使用旧看板时只能定位编排和落库，不能判定配套 HTTP 接口通过。

```powershell
python -c "import sys; sys.path.insert(0, 'src'); from dashboard.audit_store import SQLiteAuditLogStore as Store; assert callable(getattr(Store, 'capture_hall_receipts', None))"
if ($LASTEXITCODE) { throw '缺少看板回执接口，联合复验受阻' }
python -m pytest -q --tb=short --junitxml "$evidence/audio.xml" tests/scenarios/check_hall_audio_review.py
if ($LASTEXITCODE) { throw '双站录音复核未通过' }
$audio = [xml](Get-Content -Raw -Encoding utf8 "$evidence/audio.xml")
if ($audio.SelectNodes('//testcase').Count -ne 10 -or $audio.SelectNodes('//skipped|//failure|//error').Count) { throw '缺项、跳过或失败' }
```


## 2026-12-18 定向验证

#29 基于 `4fa1b25` 叠加本次测试改动。分别在该版本和 main `39b1c2d` 加 #29 的副本上执行中断、异常收尾、占用计时、长稳 I/O 及实时时钟相关检查，各 39 项通过。

五方隔离组合使用 #43 `249b807`、#40 `d857053`、#42 `3158005`、#44 `8ce975e` 及上述 #29 测试增量。未改业务源码。39 项长稳相关检查、35 项新增联合用例、20 项原审计、114 项离线准入、5 项队列同步与停止、12 项站点配置合计 **225 项通过，0 失败，0 跳过**。Starlette 测试客户端有一项 httpx 弃用提示。

本次 225 项定向回归与 225 种停机交错是两组不同的测试。后者本轮只核对收集和参数，随最终集成版本统一执行。

## 开放问题与验收条件

1. [P0-07 严格校验反例](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/pull/43#issuecomment-7841578963)仍开放。在临时目录为两站各准备同站、审核日期有效、非占位的合成正例。仅改变站点范围为外站，或仅去掉 approved_at。固定有效测试动作表，以 validate-config 加 --strict-production 复测。四个负例都应非零退出，模拟 hardware 自检 formal_hall_kb 失败且无派发。补混合库对照，避免不同条目拼出合法条件。不得修改现场审批文件或用测试夹具替代生产校验。
2. [P0-05 调用限制](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/pull/44#issuecomment-7840904933)继续保留。业务入口绑定取消信号，无绑定独立直调尚有迟发反例。已受理请求按实际回执追踪号补停，失败必须锁定恢复。
3. 随包演示库此前标准题 0/30、越界转人工 10/10。保留原始问题与阈值，正式两站知识库需逐站核验。动作审批、语音实听及现场授权另核。
4. 等最终集成 SHA 公布后，分别记录纯集成全仓与叠加测试后的结果。逐条核对 32 项、停机矩阵及 [双站虚拟长稳](../soak_results.md)。每站完整 28,800 秒、10 秒步长、1,800 秒快照。独立保存终态报告、检查点、退出码和中断原因，不能拼接中断前后的时长。虚拟时长、真实墙钟及真机记录分别签核。
