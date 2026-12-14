# 跨点位声明式配置迁移（04-12）30 分钟计时记录表与标准作业规程

> **目标指标（加分项 `04-12`）**：从原测试点位切换至新点位（例如：**8 楼室内大厅模拟点位** ↔ **一层门洞坡道模拟路口点位**），仅通过复制/修改声明式 YAML 配置完成迁移与首轮闭环验证，**全程总耗时 ≤ 30 分钟**，且**零业务源码改动**。  
> **维护人**：简浩（`@xuchuanKing`）｜**关联单号**：Issue `#2`

---

## 一、已预置跨点位配置清单（`configs/sites/`）

| 点位编号 | 配置文件路径 | 场地物理约束要点 | 默认网络与音频模式 |
| :--- | :--- | :--- | :--- |
| 点位 A | `configs/sites/jiangan_8f_hall_sim.yaml` | 8 楼约 45㎡ 木地板（`indoor_floor_protection_required: true`，上电前必铺旧地毯）；平地面（`outdoor_slope_present: false`）；3 个模拟业务窗口 | `offline_lan` + `prefer_offline_audio: true` |
| 点位 B | `configs/sites/jiangan_1f_ramp_junction_sim.yaml` | 一层门洞转弯处与室外大院水泥路（`outdoor_slope_present: true`，双人旁护+手持无线急停）；180° 锥桶模拟丁字路口 ROI + 巡逻航点 | `offline_lan` + `prefer_offline_audio: true` |

---

## 二、30 分钟跨点位迁移标准步骤与计时记录表

> 每次跨点位迁移演练（本地模拟或江岸交警大队真机复测）均由计时员按表如实记录，保存记录用于赛段验收与答辩举证。

**演练日期**：`____年__月__日` ｜ **迁移方向**：`[ ] 8楼大厅 -> 1层门洞路口  [ ] 1层门洞路口 -> 8楼大厅  [ ] 其他：______`  
**操作人**：`__________` ｜ **计时核验人**：`__________` ｜ **运行模式**：`[ ] simulation  [ ] hardware`

| 阶段 | 标准迁移操作内容 | 预算耗时 | 开始时刻 | 结束时刻 | 实测耗时（分） | 通过标志 | 状态 |
| :--- | :--- | :---: | :---: | :---: | :---: | :--- | :---: |
| **1. 场地与物理安全准备** | 8 楼铺设旧地毯并划定 ≥2m 半径；或一层门洞摆设锥桶隔离区、确认坡道安全看护位与无线急停；接入便携路由器/网线 | ≤ 6 min | `__:__` | `__:__` | `____` | 物理防护就位、局域网 `10.42.10.x` 互通 | `[ ]` |
| **2. 声明式点位配置切换** | 基于 `configs/scene_template.yaml` 或 `configs/sites/*.yaml` 调整 `site_id`、窗口指引、`perception.lanes[].stop_line`、`perception.roi_polygons`、`waypoints` 及 `mode`（严禁改业务代码） | ≤ 6 min | `__:__` | `__:__` | `____` | 目标点位 YAML 保存完成 | `[ ]` |
| **3. 合规红线 CLI 校验** | 运行 `orchestrator.cli validate-config` 校验目标 YAML、动作表与离线红绿灯方案 | ≤ 2 min | `__:__` | `__:__` | `____` | 返回码 `0`，输出 `"status": "PASS"` 且 `"compliance_verified": true` | `[ ]` |
| **4. 相机 ROI 与离线媒体核对** | 核对 16kHz 单声道 `.pcm`/`.wav` 离线音频文件就绪；按车道调整停止线并回读两个端点，另核对头盔区和禁停区多边形 | ≤ 6 min | `__:__` | `__:__` | `____` | 离线音频可播放、ROI 贴合锥桶边界 | `[ ]` |
| **5. 启动自检（`SELF_CHECK`）** | 触发 `MissionOrchestrator.run_self_check()` 核验动作/音频/导航/急停/日志/感知健康状态 | ≤ 3 min | `__:__` | `__:__` | `____` | `SelfCheckReport.passed == True`，进入 `IDLE` | `[ ]` |
| **6. 首轮端到端闭环验证** | 跑通 1 轮受控问答（含 1 条越界转人工）、1 次双源叫号、1 轮标准手势+离线语音同步、1 次手动停止与人工恢复 | ≤ 5 min | `__:__` | `__:__` | `____` | 零越权、零真车流指令、离线播报正常、急停复位通过 | `[ ]` |
| **合计** | **全流程端到端跨点位迁移总耗时** | **≤ 28 min（红线 ≤ 30 min）** | `__:__` | `__:__` | **`____`** | **总耗时 ≤ 30 分钟且零源码修改** | **`[ ]`** |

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
