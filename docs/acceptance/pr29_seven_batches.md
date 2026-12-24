# PR #29 · 七批整改后的场景验收与交付

**2026-12-20 · 离线验证，暂不放行真机。** 双站在缺少重定位证明时仍会发出规划请求，优先阻断自主巡逻。联合专项 512 项全部通过，配套全仓仍有 31 项失败，其中 18 项来自本 PR 的场景验收。另 13 项与 10 项跨组门禁由 [PR #46](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/pull/46) 分开跟踪。门禁与 pytest 有覆盖重叠，不相加。

## 简浩已完成的修改

| 批次 | 交付与边界 |
|---|---|
| 一 | [首次联调 R01–R20](first_robot_integration_checklist.md) 和 [站点准入](site_readiness_checklist.md) 分开核对普通停止、接管、软件和实体急停，增加电池、地图、标定、权限和实听记录。[迁移](site_migration_30min_log.md) 按两方向分别计时，每次 ≤ 30 分钟。[长稳](soak_results.md) 区分加速、实时仿真与真机连续 28,800 秒。 |
| 一 | [验收台账](a3u_review_32/README.md) 和 [现场记录](a3u_review_32/field_record.md) 分离历史准备与现场证据。[清单检查器](../../tests/scenarios/check_acceptance_inventory.py) 核对 510 个历史节点及 2 个增量，含 225 个停机交错。缺失、重复、意外节点和执行失败都阻止签核。 |
| 二 | 新增 [协议回放](../../tests/scenarios/test_a3u_protocol_compatibility.py)、[导航准入](../../tests/scenarios/test_navigation_readiness.py)、[物理同步证据校验](../../tests/scenarios/physical_sync_evidence.py) 和 [校验器测试](../../tests/scenarios/test_physical_sync_evidence.py)。[复验说明](a3u_protocol_navigation_sync.md) 保留 20 轮、P95 ≤ 500 ms、同一时基、原件摘要及误差边界。44 个合成验证用例通过，实际起声和起动仍待现场测量。 |
| 三 | 由 #46 补强 C02、C07、C08、C11。#29 保留业务场景断言。 |
| 四 | [站点迁移测试](../../tests/scenarios/test_site_config_migration.py) 扩至 15 项，独立树和联合版均通过。核对模板、1F、8F 的交付路径和从其他工作目录运行的严格校验。未修改正式配置、知识库或审批状态。 |
| 五 | [离线准入](../../tests/scenarios/test_offline_admission.py) 修正回放清单、旧版发布接口及异常观测。[感知配时](../../tests/scenarios/test_perception_and_timing_eval.py) 区分采集来源、标定和预期站点。[HDU 自测](../../tests/scenarios/test_hdu_replay.py) 新增 5 项。原 464 个失败中，157 个在 main 加 QA 后通过，292 个依赖协作源码，15 个仍失败。另有 1 个动作回执差异在联合版出现。 |
| 六 | 导航和协议增加 20 项，覆盖任务与探活共用缓存、动作冲突回执及复位串号、告警清零与异常急停帧。原 16 项失败保留，新增 2 项缓存失败。 |
| 七 | 用 #46 的两套快照区分业务源码与配套测试版本。18 个场景在两套快照都失败。未改动单元或故障注入测试。 |

## 18 项场景失败与复验责任

以下编号对应 #46 的 [31 项完整节点清单](https://github.com/cgvhkjn/wuhan-a3u-police-traffic/blob/test/cross-team-contract-gate/docs/acceptance/joint_failures_31.csv)。数量按 pytest 参数节点统计，同一问题可覆盖多个节点。

| 编号 | 数量 | 实测 | 需要配合及通过条件 |
|---|---:|---|---|
| S01–S08 | 8 | 1F、8F 分别回放缺定位、异图、异站航点、自检后转 PASSIVE。均有规划 RPC、在途号、PATROL 与 RUNNING 审计，派发阶段未回读运控。 | 任玉印 #43 在派发前核对准入，吴鑫 #44 提供定位来源、时效与运控回读。应明确拒绝，零规划、无在途任务、不进巡逻、无运行审计。补同站可信定位正例后，逐一改变地图、目标、时效和模式。 |
| S09–S12 | 4 | 两站 UNDEFINED 和 INVALID 均被当作健康。 | 吴鑫核对探活解析，任玉印确认在线与可派发的边界。冷启动异常、窗口内复用、有效 IDLE、再次异常依次返回假、假、真、假，仅查询三次。 |
| S13–S14 | 2 | 同号任务返回 INVALID 后已解析为 UNDEFINED，同一限频窗口探活仍为真。 | 吴鑫修正任务状态与探活缓存。保持未决任务号，不提前重查或误报健康。 |
| S15 | 1 | 可信 CommonState_FAILURE 被当作提交未确认，项目已有的 CommonState_FAILED 可明确拒绝。 | 吴鑫核对动作适配，任玉印复核关联播报。两种明确拒绝都返回 False，无自动重发。超时与矛盾响应须保留待核目标，只有同号成功复位可解锁。 |
| S16–S18 | 3 | TOF 7 路、传感器 6 路及限位 3 路未保留在解码对象中。 | 任玉印补可追溯契约，吴鑫复核解码。各路逐位置位、清零、叠加有线急停时保留布尔值，无错位、串扰或残留。禁止由异常帧清掉硬停。 |

异图、异站航点、模式变化三类输入目前共同缺定位证明，各自独立拦截仍未验证。各告警的联动策略需另行签核。模拟地图和航点不得直接用于现场。

## 回归记录与复验

| 范围 | 通过 | 失败 | 跳过 |
|---|---:|---:|---:|
| 本 PR 单独运行默认全仓 | 706 | 471 | 2 |
| 本 PR 单独运行原专项 | 40 | 472 | 0 |
| 联合版原专项，含清单复核 | 512 | 0 | 0 |
| 联合版协议和导航两文件 | 72 | 18 | 0 |
| 原联合全仓，采用 main 单元与故障注入 | 1148 | 123 | 2 |
| 配套联合全仓，另带入协作 PR 的测试变更 | 1775 | 31 | 2 |

各行独立运行，范围重叠。两项跳过分别缺少 faiss 和本地 BGE 模型目录。单分支依赖尚未集成，默认回归失败须保留。专项含非默认收集文件，未覆盖全部导航和协议用例。检查器操作见[专项台账](a3u_review_32/README.md)。

本次使用 Windows、Python 3.12.13、pytest 9.2.0。以 main `39b1c2d` 为底，叠加 #40 `58b52e6`、#42 `3158005`、#43 `454a7c8`、#44 `40cf64c` 的业务目录和 #29 `30b5dba` 加本轮验收改动。#46 工具单独运行。复验时记录每方实际 SHA，分别保存默认全仓、专项与门禁的 JUnit 或 JSON、原始退出码。原件和个人信息只在受控证据目录留存。

```powershell
python -m pytest -p no:cacheprovider -q --tb=short tests/scenarios/test_navigation_readiness.py tests/scenarios/test_a3u_protocol_compatibility.py
python -m pytest -p no:cacheprovider -q --tb=short
```

简浩负责核对新旧节点、审批原件、正式知识库和三份配置的严格 CLI 回执，再安排获批范围内的物理同步、双向迁移和八小时真机复验。缺少现场证据时保留待验状态。
