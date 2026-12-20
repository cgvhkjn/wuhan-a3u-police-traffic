# A3 Ultra 协议、导航准入与物理同步复验

与[首次联调 R13–R20](first_robot_integration_checklist.md)、[现场记录](a3u_review_32/field_record.md)配套。沿用项目 20 轮、P95 ≤ 500 ms 判据。所有 pytest 用例均离线执行，hardware 只选择适配器和编排分支。禁止把故障回放接到设备上。现场操作以[随设备手册](https://agirobot.feishu.cn/wiki/FxuywsIedi44cnkSEVFcoKTCnTb)和获批方案为准。

## 1. 运行范围

从项目根目录，在 Python 3.12 和项目开发依赖下运行。以下三文件默认收集。与[原专项 512 个节点](a3u_review_32/README.md)分开核对，两批均须执行，禁止用任一批替代全仓。保留每次命令、环境、退出码、版本和工作树哈希。

```powershell
$evidence = Join-Path ([IO.Path]::GetTempPath()) ("a3u-b2-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $evidence | Out-Null
$cases = @(
    'tests/scenarios/test_a3u_protocol_compatibility.py'
    'tests/scenarios/test_navigation_readiness.py'
    'tests/scenarios/test_physical_sync_evidence.py'
)
python -m pytest -p no:cacheprovider -q -rfs --tb=short --junitxml "$evidence/batch2.xml" @cases
if ($LASTEXITCODE -ne 0) { throw '保留失败回执，按下表复核' }
```

## 2. 用例、依据与责任边界

| 文件 / 依据 | 检查与判定 | 复核人 |
| --- | --- | --- |
| [协议回放](../../tests/scenarios/test_a3u_protocol_compatibility.py) · [运控](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-01-motion_control)与[技能播放](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-10-skill_poilt) | 核对运控实际模式及播放、暂停、复位报文。合法响应中的 CommonState_FAILURE 应明确拒绝。超时、畸形回执要求保留未知状态，禁止自动重发 | 适配、编排 |
| [音频](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-02-audio_play) | 校验 is_sucess 与兼容拼写、服务端追踪号、文件预检、状态与停止。优先级回执和播放状态均不能签核现场出声 | 适配、验收 |
| [系统状态](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-07-system_status) | 分离有线、无线、软件急停。逐通道注入 TOF、传感器和限位标志，要求解码可追溯。保留告警为项目验收要求，不推断每种告警必须触发急停。HDS 5 秒、音频和导航默认 1.25 秒检查实际 RPC 次数 | 适配、契约 |
| [导航准入](../../tests/scenarios/test_navigation_readiness.py) · [规控导航](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-09-navigation) | 两站读取实际 YAML，使用内存传输及监督器。未得到重定位成功与同图证明时发出的导航 RPC 必须为零。另叠加异图、异站航点、自检后退出 MOTION。检查未知提交、串号、暂停、取消与任务终态 | 编排、适配 |
| [同步测试](../../tests/scenarios/test_physical_sync_evidence.py) | 合成数据只验证算法、证据约束及退出码。保留原有注入抖动测试，另采集真正的物理时刻 | 验收、现场复核人 |

**导航边界。** 协议解码正例只验证任务状态。探活返回任意前缀或 UNDEFINED 均不能独立证明可导航。现有检查要求探活对未知状态保守返回失败，这是项目拟用的准入要求。若后续区分服务在线与准入，仍须验证未知状态禁止派发。各负例共同缺少已核实的定位源，不能据此声称已单独验证每项拦截逻辑。

**待队友提供。** 现场版地图与允许航点、可信定位来源、定位有效期、运控切换后的重读约定及恢复凭据。补同站重定位成功、同图、授权目标、MOTION 的正向编排，再逐一改变定位失败、陈旧、异图、越界和控制权。核对受理号、同号状态、实际到达、取消与未决记录。模拟地图 1 / 2 和示例航点不能直接派发到现场。缺上述证据不签导航通过。

### 双站回放和协议复测

复测前保留旧节点标识。分别记录原失败节点、新增用例、其余场景和全仓结果。单独跑 #29，再用相同测试在联合快照中复跑。记录各模块实际 SHA 和工作树差异，禁止用另一个版本的通过数冲抵失败。

| 范围 | 验收侧的复现与判据 | 需要配合的接口 |
| --- | --- | --- |
| 两站各 4 种派发输入 | 从两站 YAML 取本站与另一站的地图、航点。保留缺定位、异图、异站航点、自检后转 PASSIVE 四项。记录运控回读与实际规划报文。应明确拒绝、零派发、无在途任务、未进入 PATROL、无 RUNNING 审计。无关自检失败或事后撤销均不算通过 | #43 在派发前核验准入，#44 提供可信定位和运控回读。另测启动前 PASSIVE 必须阻断自检 |
| PNC 探活、任务轮询 | 对 UNDEFINED 及未知枚举分别检查冷启动、限频窗口、恢复 IDLE 和再次异常，依次要求失败、失败、成功、失败，实际只查三次。畸形状态不可报健康。另用已受理任务读回未知枚举，保留同号未决任务，同窗口不得再发查询或复用为健康 | #44 同时核对任务查询与探活缓存，#43 确认服务在线与可派发的边界。这里采用项目的保守探活判据 |
| 动作回执 | 可信成功与明确拒绝分别验证。手册 FAILURE 和项目兼容拼写 FAILED 各自须明确返回 False，无自动重发，后续显式请求可用。超时、非成功 HTTP、携带错误或畸形响应均不能凭响应体确认。必须保留待核 ID，禁止重复动作，异号复位成功、同号复位失败均不得解锁 | #44 区分已拒绝和未确认，#43 复核未确认状态下的业务联动 |
| ROS 告警 | 同一接收端逐个置位、全部清零、组内同时置位并叠加有线急停。TOF 7 路、传感器 6 路、限位 3 路须保留严格布尔值，检查错位、串扰和残留。缺字段、整数或字符串不得清除已触发的有线急停 | #43 确认可追溯的数据契约，#44 保留原始通道。解码层的清零不代表现场允许解除急停 |

## 3. 物理同步标注与离线核对

每站每批使用一段授权连续录像，留存未剪辑原件及其 SHA-256。选定同一音视频时间轴，按实际采集顺序逐轮标注首次可见动作和首次可听到的对应音频。将原始时间码换算为整数微秒，核对音视频起点偏移。误差上界由复核人根据帧间隔、同步偏移与标注精度给出。未出声、缺动作、起点不可辨或缺轮均须保留失败记录，不能跳过后补选较好样本。

[检查器](../../tests/scenarios/physical_sync_evidence.py)读取 UTF-8 JSON。下例仅展示第一轮格式，示例哈希、时间及代号均不可作实测。正式表须填满 20 轮，不能包含额外字段。与现场记录、审计和实际追踪号逐一匹配。每轮绑定批次、站点、设备及同一时基，command_id、trace_id、event_id 各自不得复用。

```json
{
  "run_id": "EXAMPLE", "site_id": "SITE", "device_id": "ASSET", "timebase_id": "AV01",
  "mode": "hardware", "source": "physical_onsets",
  "measurement_method": "同一录像画面与音轨逐帧复核", "reviewer": "复核人代号",
  "recording_sha256": "替换为原件的64位小写十六进制摘要",
  "duration_us": 150000000, "error_bound_us": 40000,
  "samples": [
    {
      "round_no": 1, "run_id": "EXAMPLE", "site_id": "SITE", "device_id": "ASSET",
      "timebase_id": "AV01", "command_id": "CMD01", "trace_id": "TRACE01",
      "event_id": "EVENT01", "motion_start_us": 7000000, "audio_start_us": 7090000
    }
  ]
}
```

从批准的场次记录独立取得批次、站点、设备代号。原始文件与输出只留受控目录，禁止提交到仓库。

```powershell
$marks = Read-Host '标注 JSON 路径'
$video = Read-Host '原始录像路径'
$batch = Read-Host '批准批次'
$site = Read-Host '站点代号'
$device = Read-Host '设备代号'
python -m tests.scenarios.physical_sync_evidence $marks --recording $video --run-id $batch --site-id $site --device-id $device
$LASTEXITCODE
```

| 退出码 | metric | 判读 |
| --- | --- | --- |
| 0 | WITHIN_LIMIT | 20 个绝对差升序第 19 项加误差上界仍 ≤ 500 ms，待人工核原件与签核 |
| 1 | FAIL | 实测 P95 > 500 ms，不得用误差扣减 |
| 2 | INCONCLUSIVE | 实测值未超限，但加误差后跨界。保留原值，补精度或重测 |
| 2 | BLOCKED | 缺证、哈希不符、时间码异常或混批。不得外推 P95 |

加计误差是本次验收的保守复核规则，赛题指标仍按实测 P95 单列。报告另列最大值、超限轮次及每轮绝对差。工具仅核对原件哈希和人工标注，不能认证录像真伪、时长、动作、声源、授权或审计对应关系。需人工回看并在现场记录中签核，严禁将退出码 0 直接记为真机通过。
