# 跨点位声明式配置迁移（04-12）30 分钟计时记录表与标准作业规程

> **目标指标（加分项 `04-12`）**：从原测试点位切换至新点位（例如：**8 楼室内大厅模拟点位** ↔ **一层门洞坡道模拟路口点位**），仅通过复制/修改声明式 YAML 配置完成迁移与首轮闭环验证，**全程总耗时 ≤ 30 分钟**，且**零业务源码改动**。  
> **维护人**：简浩（`@xuchuanKing`）｜**关联单号**：Issue `#2`

---

## 一、已预置跨点位配置清单（`configs/sites/`）

| 点位编号 | 配置文件路径 | 场地物理约束要点 | 默认网络与音频模式 |
| :--- | :--- | :--- | :--- |
| 点位 A | `configs/sites/jiangan_8f_hall_sim.yaml` | 8 楼约 45㎡ 木地板（`indoor_floor_protection_required: true`，上电前必铺旧地毯）；平地面（`outdoor_slope_present: false`）；3 个模拟业务窗口 | `offline_lan` + `prefer_offline_audio: true` |
| 点位 B | `configs/sites/jiangan_1f_ramp_junction_sim.yaml` | 一层门洞转弯处与室外大院水泥路（`outdoor_slope_present: true`，此处仅模拟，真机须远离坡道，在平整干燥隔离区按批准方案旁护）；180° 锥桶模拟丁字路口 ROI + 巡逻航点 | `offline_lan` + `prefer_offline_audio: true` |

---

## 二、30 分钟跨点位迁移标准步骤与计时记录表

> 每次跨点位迁移演练（本地模拟或江岸交警大队真机复测）均由计时员按表如实记录，保存记录用于赛段验收与答辩举证。

**演练日期**：`____年__月__日` ｜ **迁移方向**：`[ ] 8楼大厅 -> 1层门洞路口  [ ] 1层门洞路口 -> 8楼大厅  [ ] 其他：______`  
**操作人**：`__________` ｜ **计时核验人**：`__________` ｜ **运行模式**：`[ ] simulation  [ ] hardware`

**版次与边界**　批号 ____　集成 SHA / 测试差异 ____　设备与端口类型 ____　旧 / 新 YAML SHA-256 ____　计时基准与证据 ____。两个方向各填一张。从开始场地准备或首个切换操作（取较早者）至完成首轮闭环并核清回执，包含等待与返工，实测用连续秒数。分项为建议预算，共 29 分钟。总计超过 1,800 秒、业务源码变化或任何必验项失败均不得通过。不得省略安全步骤赶时间。中止留原批次，重测另计。

| 阶段 | 标准迁移操作内容 | 预算 | 开始 | 结束 | 实测秒 | 通过标志 | 状态 / 证据 |
| --- | --- | ---: | --- | --- | ---: | --- | --- |
| 1. 场地与隔离 | 按[进场表](site_readiness_checklist.md)核授权、保护、净空、双人旁护与应急设备。8F 铺毯，1F 远离坡道、水渍和车流。接入独立局域网 | 3 min | ____ | ____ | ____ | 物理防护就绪、指定 10.42.10.x 网段互通 | ____ |
| 2. 清旧与换站 | 核清旧导航、动作、语音、队列和在途请求，记录末帧。仅切换声明式 YAML，核 site_id、模式、窗口指引与航点 | 4 min | ____ | ____ | ____ | 未决为零，旧实例与缓存隔离，配置哈希可追 | ____ |
| 3. 合规校验 | 校验站点、动作、配时和知识库。真机另按[严格校验](first_robot_integration_checklist.md)核实实际审批及正式文件 | 4 min | ____ | ____ | ____ | 退出码 0、status=PASS、compliance_verified=true，真机另需 strict_production=true、本站正式库路径一致且有效条目大于零 | ____ |
| 4. 地图与 ROI | 核地图、重定位、运动状态、帧源、分辨率和坐标变换。逐车道回读停止线两端点，核头盔区与禁停区 | 5 min | ____ | ____ | ____ | 新站首帧与标定吻合，ROI 贴合锥桶，路口及审计来源一致，无旧帧 | ____ |
| 5. 离线物料 | 逐站核对 16 kHz 单声道 PCM/WAV、审批、校验和及 HDU 回显。核 W01/W02 文案与 1F 拒绝 W03 | 5 min | ____ | ____ | ____ | 文件可用，异站拒绝，真机核实实际出声 | ____ |
| 6. 启动自检 | 核实 MissionOrchestrator.run_self_check() 的动作、音频、导航、急停、日志与感知健康，以及安全监督和告警 | 3 min | ____ | ____ | ____ | SelfCheckReport.passed == True、IDLE、无未确认项，真机另核实际端口 | ____ |
| 7. 首轮闭环 | 受控问答及越界转人工、双源叫号、标准手势与离线语音同步各一轮，普通手动停止与人工确认恢复一次 | 5 min | ____ | ____ | ____ | 零越权、零真车流指令、播报正确、各通道停止确认并核实停稳和授权恢复 | ____ |
| 合计 | **两方向分别签核** | 29 min | ____ | ____ | ____ | **每方向 ≤ 30 分钟，零业务源码修改，全部环节有证据** | ____ |

普通停止不验证急停复位。软硬急停均不作迁移演示，相关验收另列授权与证据。素材、许可或真机条件不足填阻塞，模拟闭环单列。首轮抽查不抵扣完整同步与停机矩阵。

---

## 三、迁移校验标准命令速查

两套点位均已声明车道。按 `roi_id` 逐条修改 `perception.lanes[].stop_line` 的两个像素端点，1 楼主道和支道分别核对。若同时定义了顶层 `lanes`，加载器优先读取顶层。仅在没有显式车道时才使用 `perception.roi_polygons.stop_line` 简写。修改后用下面的命令回读目标文件，记录车道 ID 和两个端点，与现场标定逐一比对。CLI 校验通过不能替代坐标核对。

```powershell
# 在仓库根目录执行（Windows PowerShell）
$env:PYTHONPATH = "src"

# 校验 8 楼室内大厅模拟点位
python -m orchestrator.cli validate-config configs/sites/jiangan_8f_hall_sim.yaml `
  --actions configs/approved_actions.yaml `
  --timing-plans configs/traffic_timing_plans_template.yaml

# 校验一层门洞坡道模拟路口点位
python -m orchestrator.cli validate-config configs/sites/jiangan_1f_ramp_junction_sim.yaml `
  --actions configs/approved_actions.yaml `
  --timing-plans configs/traffic_timing_plans_template.yaml

# 回读实际生效的停止线。迁移到新文件时替换路径。
$site = "configs/sites/jiangan_1f_ramp_junction_sim.yaml"
python -c "import sys; from perception import load_scene_config; print([(l.roi_id, l.stop_line) for l in load_scene_config(sys.argv[1]).lanes])" $site

# 跑通跨点位配置迁移自动化测试
python -m pytest tests/scenarios/test_site_config_migration.py -v
```
