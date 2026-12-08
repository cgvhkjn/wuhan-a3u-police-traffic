# 开源模型、工具与第三方依赖许可登记表

> 兑现赛前申报表 `B13` 承诺：全队在开发过程中引入的所有框架、工具、开源模型权重与官方 SDK，均在此统一登记来源、版本与许可证，并严守合规红线与自主代码核算规范。

| 类别 | 名称 | 拟用版本 / 来源 | 许可证（License） | 用途与部署方式 | 许可风险提示 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| 运行时 | Python | `>=3.10` (当前 3.12) / python.org | PSF License | 全系统开发语言（全本地运行） | 低（宽松） |
| 契约/配置 | Pydantic / PyYAML | `>=2.9` / `>=6.0` (PyPI) | MIT | 强类型契约校验与跨点位配置解析 | 低（宽松） |
| 后端服务 | FastAPI / Uvicorn | `>=0.115` / `>=0.32` (PyPI) | MIT / BSD-3 | 本地适配与浏览器复核看板服务 | 低（宽松） |
| 本地存储 | SQLite | Python 标准库内置 | Public Domain | 本地任务/事件日志留存与断网去重补传 | 无 |
| 机器视觉 | OpenCV (`opencv-python`) | PyPI | Apache-2.0 | 图像解码、ROI 标定与几何越线判定 | 低（宽松） |
| 目标检测（宽松首选） | RT-DETR / YOLOX | PaddleDetection / Megvii | **Apache-2.0** | 头盔、车辆、行人、障碍与压线检测 | 低（商用友好，优先） |
| 目标检测（原型备选） | YOLOv8n/s / YOLO11 | Ultralytics | **AGPL-3.0** | 快速原型验证与检测对比 | **注意**：若最终部署要求闭源商用需替换为 Apache-2.0 模型或开源合规 |
| 目标跟踪 | ByteTrack | FoundationVision | MIT | 匿名多目标跟踪（严禁绑定身份信息） | 低（宽松） |
| 知识库检索 | BM25 + BGE-small-zh + FAISS | BAAI / Meta | MIT | 车管审核知识库纯本地受控检索 | 低（宽松） |
| 离线语音 | FunASR / Sherpa-ONNX | ModelScope / k2-fsa | MIT / Apache-2.0 | 离线语音识别与本地合成（无网兜底） | 低（宽松） |
| 机器人 SDK | 智元 AimDK A3 Ultra | `v3.3` (`open.agibot.com`) | 官方赛事授权 | HTTP JSON RPC 与 ROS2 Jazzy 本体控制 | 严守第 4 章禁碰 MDU 与轮询频控约束 |
| 测试框架 | Pytest / Ruff | PyPI | MIT | 单元、故障注入与代码静态检查 | 低（宽松） |

## 自主代码核算约定
1. 全体队员仅在个人特性分支开发，使用规范 Conventional Commits 提交（`feat:` / `fix:` / `test:` / `docs:`）。
2. 禁止将第三方开源仓库源码直接整包复制进 `src/`，所有第三方库通过依赖包管理引入；模型权重不入 Git。
