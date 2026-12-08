# 远征 A3 Ultra（AimDK V3.3）精确通信协议与安全红线规范

> 本规范提取自智元官方在线文档（`open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide`），由队长（任玉印）统一冻结维护。全队接口适配与测试均须以此为准。

---

## 一、机载三计算单元拓扑与硬性约束

| 计算单元 | 内网默认 IP | 硬件规格 | 运行模块 | 部署约束（违反可能摔机且不保修） |
| :--- | :--- | :--- | :--- | :--- |
| **HDU** | `10.42.10.10` | RK3588S2 · 16GB · 128GB | `hal_audio`、`TTSService`、头部相机/IMU、Wi-Fi/5G | 可按官方打包运行轻量交互脚本，严禁修改系统配置或 `apt` |
| **ADU** | `10.42.10.11` | NVIDIA Thor · 64GB · 358GB | `pnc`、`slam`、`mm`、深度相机/雷达、急停控制 | 高算力单元，可运行视觉/导航业务；严禁改系统内核配置或 `apt` |
| **MDU** | `10.42.10.12` | RK3588 · 16GB · 256GB | `mc`、`motion_player`、`hds`、`skillpilot` | **绝对禁止在 MDU 部署任何二次开发程序！** |

### 安全轮询频率铁律（由 `src/contracts` 强制校验）
- **持续轮询的状态类 RPC**（如 `HDSService/GetAlertList`）：频率必须 **`≤ 0.2 Hz`**（间隔 **`≥ 5.0 秒`**）。
- **短时状态查询 RPC**（如 `TTSService/GetAudioStatus`、`PncService/ActionGetState`）：频率必须 **`< 1.0 Hz`**（建议间隔 **`≥ 1.25 秒`**）。

---

## 二、核心 HTTP JSON RPC 接口清单（`Content-Type: application/json`）

### 2.1 语音播报与离线音频（HDU `10.42.10.10`）
> **关键陷阱**：`PlayTTS` **依赖联网**且最大仅 1024 字节（约 200 汉字），返回字段拼写为 `is_sucess`（非 `is_success`）且返回 `trace_id` 会追加随机后缀！武汉江岸交警大队**无 Wi-Fi**，因此离线/无网模式必须无缝切换至 `PlayMediaFile` 或 `HalAudioService/PlayFile`！

| 能力 | URL | 核心入参 | 关键出参 / 备注 |
| :--- | :--- | :--- | :--- |
| 在线 TTS 播报 | `http://10.42.10.10:59301/rpc/aimdk.protocol.TTSService/PlayTTS` | `text`, `priority_level:"INTERACTION_L6"`, `domain`, `trace_id`, `is_interrupted:true` | 依赖联网；`≤1024B`；保存返回的 `trace_id` |
| 离线音频播放（推荐） | `http://10.42.10.10:59301/rpc/aimdk.protocol.TTSService/PlayMediaFile` | `file_name`（16kHz 16位单声道 `.pcm` 或标准 44B 头 `.wav`）, `priority_level:"INTERACTION_L6"`, `domain`, `trace_id`, `is_interrupted:true` | 相对路径读 `/agibot/data/var/interaction/audio/`；文件不存在也会静默返回 `is_sucess:true` |
| 查询播报状态 | `http://10.42.10.10:59301/rpc/aimdk.protocol.TTSService/GetAudioStatus` | `trace_id` | `tts_status.tts_status`: `TTSStatusType_InQue` / `Playing` / `End` / `Stop` / `Error` / `NOTInQue` |
| 按 `trace_id` 打断 | `http://10.42.10.10:59301/rpc/aimdk.protocol.TTSService/StopTTSTraceId` | `trace_id` | HTTP 200 即表示打断请求成功 |
| HAL 音频直放/直停 | `http://10.42.10.10:56666/rpc/aimdk.protocol.HalAudioService/{PlayFile,StopPlay}` | `file_name`（位于 `/agibot/data/var/hal_audio/file/`）；`StopPlay` 传 `{}` | 离线兜底立即停止所有音频 |
| 音量读取/设置 | `http://10.42.10.10:51048/rpc/aimdk.protocol.RobotFunctionSettingService/ConfigControl` | `operation:"ConfigControlOperation_SetConfig"`, `configs:{key:"SystemVolume", value:"0-100"}` | — |

### 2.2 标准动作与技能播放（MDU `10.42.10.12`）
- **动作播放/暂停/复位**：`http://10.42.10.12:56444/rpc/aimdk.protocol.MotionCommandService/SendMotionCommand`
  - 入参：`motion_id`（`.mcap` 绝对路径）、`duration_ms`、`cmd_end`（完成后自动复位）、`cmd_pause`（暂停）、`cmd_reset`（立即中止并复位到初始姿态）、`cmd_repeat`（循环）。
  - 出参：`state == "CommonState_SUCCESS"`。
- **表情播放/暂停**：`http://10.42.10.12:52893/rpc/aimdk.protocol.SkillPilotService/{PlayEmoticon, StopEmoticon}`（`priority: 440`）。

### 2.3 规划导航与任务控制（ADU `10.42.10.11`）
> **前置条件**：① 重定位成功且 `map_id` 一致；② MC 状态切换至 `motion` 模式；③ 必须保存下发返回的 `task_id`（后续 Pause/Resume/Cancel 必须匹配 `task_id`）。

- **到点导航**：`http://10.42.10.11:53176/rpc/aimdk.protocol.PncService/PlanningNaviToGoal`（`task_id`, `map_id`, `target_id`, `guide_line_id:0`, `ackerman_mode:false`；精度约 0.4m）
- **到 2D 位姿导航**：`http://10.42.10.11:53176/rpc/aimdk.protocol.PncService/PlanningNaviToPose2D`（`pose:{position:{x,y}, angle}`）
- **任务查询/控制**：`http://10.42.10.11:53176/rpc/aimdk.protocol.PncService/{ActionGetState, ActionPause, ActionResume, ActionCancel}`
  - 状态枚举：`PncServiceState_IDLE` / `RUNNING` / `PAUSED` / `SUCCESS` / `FAILED`

### 2.4 急停与健康告警（ADU `10.42.10.11` / MDU `10.42.10.12`）
- **主动软件急停**：`http://10.42.10.11:56422/rpc/aimdk.protocol.HalEmergencyService/SetEmergencyCommand`
  - 入参：`{"cmd": {"software_emergency_stop": true}}`；出参 `state == "CommonState_SUCCESS"`。
- **健康诊断告警列表（≤ 0.2 Hz）**：`http://10.42.10.12:50587/rpc/aimdk.protocol.HDSService/GetAlertList`
  - 入参：`{}`；重点监测 `AlertLevel_H1_FATAL`（摔倒风险，立刻接管）、`AlertLevel_H3_ERROR`、`alert_code == "A2000003"`（急停拍下）。

---

## 三、ROS 2 Jazzy Topic 订阅规范（高频传感器与状态）

外部工控机有线连接环境配置：
```bash
source /opt/ros/jazzy/setup.bash
export ROS_DOMAIN_ID=232
export ROS_SUPER_CLIENT=TRUE
export ROS_DISCOVERY_SERVER="10.42.10.10:11811;10.42.10.12:11811"
```
**QoS 强制一致**：`history=KEEP_LAST`, `depth=10`, `reliability=BEST_EFFORT`。

| 类别 | Topic 名称 | 消息类型 / 分辨率 |
| :--- | :--- | :--- |
| 急停状态 | `/hal_state/emergency/pb_3Aaimdk_2Eprotocol_2EEmergencyStateChannel` | `wired_emergency_stop` / `wireless_emergency_stop` / `software_emergency_stop` / `reason` |
| BMS 电量 | `/aima/bms/data/pb_3Aaimdk_2Eprotocol_2EBmsStateChannel` | 双电池 `bms_datas`（电压/电流/温度/电量百分比/异常状态） |
| 播报状态 | `/interaction/tts_status` | 需 `normal` 交互模式；含 `trace_id`、`tts_status` |
| 头部双目 RGB/H265 | `/hal/head_stereo_{left,right}_fisheye_camera/{rgb,stream}` | `2400*1800 @ 30FPS` |
| 头部环视鱼眼 | `/hal/head_{left,right,rear}_fisheye_camera/{rgb,stream}` | `1920*1536 @ 30FPS` |
| 胸前 D457 RGB/Depth | `/hal/chest_front_d457_camera/{rgb,depth,stream}` | `1280*720 @ 30FPS`（如需 ROS2 后端可按 7.6 节评估） |
| 激光雷达 | `/hal/neck_middle_livox_lidar/pointcloud` | `sensor_msgs::msg::PointCloud2` |
