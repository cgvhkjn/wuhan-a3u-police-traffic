# 12 月 22 日独立复验与待确认项

仅覆盖离线模拟。依据 [队长给 QA 的补充](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/pull/46#issuecomment-7943607429) 和 [全队分工](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/issues/45#issuecomment-7943602629)。使用 Windows x64、CPython 3.12.13、pytest 9.2.0、FastAPI 0.168.0、httpx 0.29.0。按问题分别建独立副本。本轮未叠加 #44，未跑六方联合门禁。

## #29 固定清单

从 `cd688b4` 出发。原检查器返回 1，仅多出缺日期、缺审核人、仅异站三个节点。人工核查后按 [台账说明](a3u_review_32/README.md) 固定为 510 + 2 + 3，保留历史 CSV。检查器收集返回 0，515 项无缺失、重复、多余。**执行仍为 BLOCKED**。仅在独立的 #29 业务版本跑原版和修改版专项，均为 40 通过、475 失败，pytest 和同批 JUnit 检查退出均为 1。按完整节点号比较 515 个状态，无变化。本次修复只解决清单差异。

| #29 单分支失败文件 | 失败数 |
|---|---:|
| test_stop_interleavings | 260 |
| test_offline_admission | 115 |
| test_alarm_clock | 46 |
| check_audit_recovery | 29 |
| test_publicity_handover | 9 |
| test_audit_identity | 7 |
| test_flow_site_binding、check_dual_site_queue | 各 4 |
| check_compensation_shutdown | 1 |

三项 KB 新反例在此旧分支的构造阶段即遇到不支持 `site_id`，未执行到硬件准入断言。用 main `39b1c2d` 加 #42 `6b018e5` 的大厅、看板目录独立验证，三组缺件均计 0，合法对照计 2，4/4 通过。这四项只覆盖库计数。队长在不同组合上的 515 全过留待原场景联合重验。

新增检查器自测、双向换站和原有站点迁移合计 18 过，退出 0。复跑命令如下，完整专项及核对命令见上方台账。

```powershell
python -m pytest -p no:cacheprovider -q tests/scenarios/test_acceptance_inventory.py tests/scenarios/test_offline_handoff.py tests/scenarios/test_site_config_migration.py
```

## #37 审计关联号

[Issue #37](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/issues/37) 原始范围为叫号轮次和关联事件号在存储、回读、补传时保真，同时不豁免伪造值和自由文本。

| 独立副本 | 原始 20 | 追加 30 | 看板与大厅自测 | 总计 |
|---|---:|---:|---:|---|
| main `39b1c2d`，含 #39 | 20 过 | 1 过、29 失败 | 91 过 | 112 过、29 失败，退出 1 |
| main 加 #42 `6b018e5` | 20 过 | 30 过 | 101 过 | 151 过，退出 0 |

两组只外加 #29 同一版 `test_audit_identity.py` 和 `check_audit_recovery.py`。第二组替换 #42 的 `src/dashboard`、`src/hall_service` 和对应两个单测文件。主线 29 项均因 `create_app` 不接受 `audit_site_id` 停在调用处，不能据此声称出现 29 个隐私缺陷。#42 上包含双站冷读、空回执、补传、复核冲突和回滚、来源冲突、未知列过滤、无绑定和异站拒绝。未卸掉站点约束迁就旧接口。

**关闭建议**。按原问题可确认 #39 修复，若以 #29 扩展 50 项为统一关闭标准，建议等 #42 合入后在 main 重跑再关。此处未变更 Issue 状态。

```powershell
python -m pytest -p no:cacheprovider -q tests/scenarios/test_audit_identity.py tests/scenarios/check_audit_recovery.py tests/unit/test_dashboard_audit.py tests/unit/test_hall_dashboard_integration.py
```

## 10 项公共测试的复现和分工

main `39b1c2d` 上仅替换 #43 `df5a057` 的 `src/contracts`、`src/orchestrator`。原 10 项全部失败，退出 1。另建工作区诊断脚本，按下表验证 10 组行为，10 过，退出 0。公共测试和业务实现均未改动。诊断结论不替代原节点或整仓验收。

| 原失败点 | 独立对照实测 | 建议归属与缺口 |
|---|---|---|
| 故障注入 438 双站、945、runtime 174 | H1 或安全通道失联进入 ESTOP 并保持人工控制。危险未消拒绝，消警后软件急停未解除仍拒绝，模拟独立清除后人工恢复至 IDLE。监督器再次失联触发急停 | 队长确认安全语义后更新公共测试，保留拒绝与重新失联对照 |
| 故障注入 577 | 审计不可写拒绝恢复，业务零动作零播音。恢复可写才准人工恢复。写审计抛错仍能急停 | 队长确认 S01 测试归属 |
| 故障注入 749 | 导航未结算拒绝恢复，迟到 101 仅取消一次、无残留。新急停作废旧号，风险版本再增后缺号和旧号均拒绝，当前授权恢复后旧任务未复活 | 队长确认 F06，在适配器接入后再核回执 |
| 故障注入 2162 | 正确来源只播 A，A 答复错带 B 文件时零新增播报、来源不可信、转人工、审计 FALLBACK_HUMAN | 队长与大厅组核定公共期望，保留真实错配反例 |
| 故障注入 1528、flows 195 | 固定本站来源、独立路口和 49999 ms 快照，50000 ms 请求。缺来源、异站和错路口分别拒绝，合法 V03 出模拟推荐，U05 为 PLAN_MAIN_PEAK | 已按 #40 另做标定和时效对照，见下文。禁止在业务层补来源 |
| runtime 138 | 临时动作表配临时同站合成库通过，异站库、原路径缺库及占位动作均拒绝 | 队长确认 CLI 正例归属。合成记录仅限临时目录，不计入 C14 |

## #40 共享快照与时钟

收到尹文卓的独立对照后，用 main 加 #40 `87c1172` 的感知目录与事件队列测试，另带入 #29 的场景辅助文件及 G12。11 组配时对照、12 组队列测试和 G12 共 **24/24**，退出 0。旧夹具缺少来源，时间固定为 1000 ms，原用例仍需由共享测试负责人修正。在模拟请求与帧时间很小的场景中，仅补来源、沿用系统时钟仍会降级。真实配时器须注入与请求同基准的 `clock_ms_fn`。

来源固定为 `wuhan_jiangan_template`，实际采集路口独立固定为 `jiangan_sim_t_junction_01`，不得按请求改写。无阻塞事件。

| 对照 | 时段与主路 / 支路 / 行人 | 帧 / 请求（ms） | 结果与审计 |
|---|---|---|---|
| U05，配时替身与真实配时器 | 08:00–09:00，12 / 4 / 5 | 49990 / 50000 | PLAN_MAIN_PEAK，SIMULATION_ONLY |
| V03，请求 outside_qa_99 | 10:00–11:00，4 / 4 / 5 | 59990 / 60000 | NO_VALID_DATA，INTERSECTION_MISMATCH |
| V03，本站同路口 | 同上 | 59990 / 60500 | PLAN_OFF_PEAK，SIMULATION_ONLY |

另测两种缺来源、异站、默认系统时钟、陈旧 60001 ms、未来 1 ms 均无有效方案。帧龄 60000 ms 仍可用。这里只对照配时与感知回归，未复测队友报告的视觉吞吐或硬件性能。

## 双站缺录音漏复核（建议阻塞交付）

按汪佩琦反馈新增 [双站显式专项](../../tests/scenarios/check_hall_audio_review.py)，不改变 515 项清单。main 仅加 #43 的契约与编排目录，使用临时同站测试库、合成 WAV、模拟媒体端口、进程内 HTTP 与临时 SQLite。两站各跑 5 项，**8 过、2 失败**，退出 1。仅 1F、8F 正常命中且移除对应录音失败。录音存在可播、映射冲突转人工、越界缺兜底转人工、主动静音仅显示均符合预期。未调用在线 TTS。

- 缺件仍命中 QA_DOC，来源核验为真，播放 0 次，审计保留 `AUDIO_FAIL`、`offline_media_unavailable`、`audio_accepted=false`。HTTP 的 `needs_human_review` 和 SQLite 的 `human_review_required` 均为假，重开数据库后按待复核查询找不到该事件。
- #43 `df5a057` 的 `src/orchestrator/state_machine.py` 第 4106–4148 行先生成失败事实，落库复核条件只额外包含 AUDIO_TOO_LONG 和 UNCONFIRMED，返回原答复也没有标记复核。
- 另在 main 加 #42 的看板与大厅副本上用合成上游回执做两站四种布尔组合，8/8 通过，退出 0。可信来源下，HTTP 的 needs_human_review 取答复标志，human_review_required 取答复与回执标志的逻辑或，重开数据库的队列只取持久化标志。main 旧看板没有独立 HTTP 回执字段。两组实验分开执行。
- 建议由编排侧先保留失败类型、命中文档和核验事实，再对可信命中、非静音、录音不可用同时设置返回答复和持久化复核标志。不得改记为播放成功，原错配仍应 FALLBACK_HUMAN。联合复验要求配套看板回传同一事件号、失败类型和音频状态，两个 HTTP 标志均为真，重开 SQLite 可在本站待复核列表查到该事件。原四组对照保持通过。

```powershell
python -m pytest -p no:cacheprovider -q tests/scenarios/check_hall_audio_review.py
```

## C14 交接

模板、1F、8F 的正式库路径均指向缺失的 `configs/hall_kb_approved.yaml`。三份严格检查各退出 1，首项失败为三项动作审核人仍待确认，缺库由路径检查另证。均未静音，文档录音映射为空，人工兜底路径为空。84 条候选路径唯一，含与站点 YAML 逐字相符的窗口文字 10 条、叫号 40 条、标准问答 30 条、人工兜底 1 条、动作 3 条。当前源码副本未提供 WAV/PCM。待正式签批、吴鑫提供分站版本、相对路径、大小、摘要及实听记录后再验。测试库和候选映射均不计正式交付。

## 交付范围

[操作手册](offline_handoff/README.md) · [模板与回滚](offline_handoff/site.md) · [版本清单](offline_handoff/versions.csv) · [演练记录](offline_handoff/rehearsal.csv)。操作手册适用于离线 ZIP 根目录，依赖与摘要不放入 Git。

Windows x64 主控模拟包使用 main `39b1c2d` 和两份站点测试，未加入未合入的业务 PR。新建 venv，无索引安装 28 个本地 wheel，两站 CLI 均通过。19 项模拟检查通过，含 15 项站点测试、2 项双向切换回退、2 项断连补传及接收端去重。Starlette 对 httpx 的弃用提示不影响本轮结果。尚缺独立人员复装、线下交接、两方向实际计时与现场验证。未连真机，未执行真实八小时长稳。
