# 远征 A3 Ultra（开发版）开发参考与接口速查

> 来源：《部署态大赛开发指导手册》（2026-12-08 版）｜目标机型：**远征 A3 Ultra（开发版）**（AimDK V3.3）

---

## 一、官方权威文档入口

- **产品用户手册**：https://www.agibot.com.cn/support/manuals/expedition/a3/user-manual
- **AimDK V3.3 开发指南与接口变更说明**：https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide
- **灵心 LinkSoul 平台文档（可选云端交互）**：https://open.agibot.com/docs/linksoul
  - 灵心使用指南（飞书）：https://agirobot.feishu.cn/wiki/K34zwszTBiDnRDkgjRJcQfpfnNb
- **官方开发问题提交入口（12 月 14 日开放）**：https://agirobot.feishu.cn/wiki/M1gLwGmZOiP6ZwkcfIBcKwE4nFg

---

## 二、武汉赛题 3 核心 RPC / Topic 接口映射

> 所有函数签名、字段与返回值以 AimDK V3.3 官方在线文档为准；`src/adapters/` 需同时提供 `Mock` 与 `A3U AimDK V3.3` 双实现。

| 能力域 | 对应赛题任务 | AimDK V3.3 核心接口 | 官方文档直达 | 负责成员 |
| :--- | :--- | :--- | :--- | :--- |
| **建图与重定位** | `04-07` 自主巡逻、`04-12` 跨点位部署 | `MappingService/StartMapping`、`StopMapping`；`RelocalizationService/StartGlobalRelocalization` | [07-08-map](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-08-map) | 吴鑫 |
| **到点导航与避障** | `04-07` 自主巡逻、`04-08` 现场侦察 | `PncService/PlanningNaviToGoal`、`PlanningNaviToPose2D` | [07-09-navigation#792](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-09-navigation#792-%E5%88%B0%E7%82%B9%E5%AF%BC%E8%88%AA-rpc-%E6%8E%A5%E5%8F%A3) | 吴鑫 |
| **导航任务状态与控制** | `04-03` 人机协同、`04-07` 巡逻监控 | `PncService/ActionGetState`、`ActionPause`、`ActionResume`、`ActionCancel` | [07-09-navigation#794](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-09-navigation#794-%E4%BB%BB%E5%8A%A1%E6%9F%A5%E8%AF%A2%E6%8E%A7%E5%88%B6-rpc-%E6%8E%A5%E5%8F%A3) | 吴鑫 / 任玉印 |
| **语音播报、追踪与打断** | `04-01` 交通宣传、`WH-B1`/`WH-B2`、`04-04`/`04-05` | `TTSService/PlayTTS`、`PlayMediaFile`、`GetAudioStatus`、`/interaction/tts_status`、`StopTTSTraceId` | [07-02-audio_play](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-02-audio_play) | 吴鑫 / 汪佩琦 |
| **动作播放与运动控制** | `04-01` 标准手势、`04-04`/`04-06` 引导 | `MotionCommandService/SendMotionCommand`（播放/暂停/复位）；底层运动控制接口 | [07-10-skill_poilt](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-10-skill_poilt#7102-%E5%8A%A8%E4%BD%9C%E6%92%AD%E6%94%BE%E6%9A%82%E5%81%9C%E5%A4%8D%E4%BD%8D%E6%8E%A5%E5%8F%A3) / [07-01-motion_control](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-01-motion_control) | 吴鑫 |
| **图像与传感器数据** | `04-04`/`04-05` 违规、`04-07` 巡逻、`WH-P1` 态势 | 传感器 / 相机 Topic 接口 | [07-06-sensor_data](https://open.agibot.com/docs/aimdk/a3-ultra/v3_3/dev_guide/07-06-sensor_data#762-%E4%BC%A0%E6%84%9F%E5%99%A8-topic-%E6%8E%A5%E5%8F%A3) | 尹文卓 |
| **知识库检索（可选灵心）** | `WH-B1` 窗口业务辅助办理 | 本地受控检索为主（无网可用）；联网可选 `POST /api/V1/open-portal/app/retriever/search/agent_kb` | [search-by-agent](https://open.agibot.com/docs/linksoul/openapi/retriever-proxy/search-by-agent#%E6%8E%A5%E5%8F%A3%E4%BB%8B%E7%BB%8D) | 汪佩琦 |

### 官方关键实现提示（务必落实）
- **语音与动作同步**：播报必须按 **`trace_id`** 跟踪状态（`GetAudioStatus` / `/interaction/tts_status`），手动停止或急停时通过 `StopTTSTraceId` 与 `SendMotionCommand`（暂停/复位）协同打断，并妥善处理暂停、中断和超时。
- **离线优先**：结合江岸区交警大队现场“无 Wi-Fi、室外无有线”限制，核心交互与知识库检索坚持**本地闭环优先**；仅在自备稳定热点/路由器条件下将灵心平台作为可选扩展通道。

---

## 三、官方远征 A3 培训视频学习分工（飞书开发手册第 3 章内嵌）

请各队员登录飞书《部署态大赛开发指导手册》按需优先观看对应课程：
- **全员必看**：`C0-1_A3 Ultra本体认知与基础操作`、`C0-2_AimDK开发环境部署与通信开发基础`
- **任玉印 / 吴鑫重点**：`C1-1_运动状态机与安全边界`、`C1-2_运动学轨迹与关节位控实践_V3.3`、`C1-3_平衡步态与行走控制`、`C1-4_资源管理与动作技能编排`、`C1-5_运动仿真与实机对照`
- **尹文卓重点**：`C2-1_感知数据通道与相机开发`、`C2-2_人脸识别与交互事件`（注：本赛题严守红线，**禁止**开启身份/人脸识别）
- **选看扩展**：`C1-6_O10Hand灵巧手操作`、`C1-7_柔顺与力控实验`
