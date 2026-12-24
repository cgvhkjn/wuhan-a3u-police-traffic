# 外部主控离线复装与交接

本包仅供 Windows x64、CPython 3.12 模拟演练。业务源码使用 main `39b1c2d`，随包测试增量详见版本清单。无机器人镜像、正式知识库、签批动作或现场授权。禁止将本包接入设备或业务网。首次启动指启动模拟实例并自检，未覆盖真实 ROS 2 生命周期。

## 复装前

1. 由未参与打包的人在干净环境操作，另设记录人。核对独立交付的 ZIP SHA-256，记录机器代号、OS、Python 完整版本、网络隔离方式和起止时间。保留原包、站点 YAML、日志和数据库的独立备份。使用新目录，禁止覆盖旧环境。
2. 仅外部笔记本保留独立 Python 主控。HDU 音频、ADU 视觉等待赛方授权并由对应组单独验收。MDU 禁装自研程序。未确认外接主机、隔离网络、目标板与写入权限前，只做离线准备。
3. 解压后在含 `SHA256SUMS.json` 的根目录运行以下 PowerShell。预装 Python 3.12（含 venv 和 ensurepip）。校验不通过立即中止。工作目录与证据目录分离。

```powershell
$ErrorActionPreference = 'Stop'
$batch = Join-Path $env:TEMP ("a3u-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $batch | Out-Null
$hashes = Get-Content -Raw -Encoding utf8 SHA256SUMS.json | ConvertFrom-Json
foreach ($item in $hashes) {
    if ((Get-FileHash -LiteralPath $item.file -Algorithm SHA256).Hash -ne $item.sha256) {
        throw "摘要不符 $($item.file)"
    }
}
if ((Get-ChildItem -Recurse -File -Force).Count -ne ($hashes.Count + 1)) { throw '包内文件数量不符' }
python -c "import sys,struct; assert sys.version_info[:2]==(3,12) and struct.calcsize('P')==8"
if ($LASTEXITCODE) { throw '需要 64 位 Python 3.12' }
python -m venv "$batch/env"
if ($LASTEXITCODE) { throw '创建环境失败' }
$python = "$batch/env/Scripts/python.exe"
& $python -m pip install --disable-pip-version-check --no-index --find-links ./wheels --only-binary=:all: -r deps-win312.txt
if ($LASTEXITCODE) { throw '依赖安装失败' }
& $python -m pip check
if ($LASTEXITCODE) { throw '依赖冲突' }
$env:PYTHONDONTWRITEBYTECODE = '1'
$env:PYTHONPATH = (Resolve-Path project/src).Path
Push-Location project
try {
    foreach ($site in Get-ChildItem configs/sites/*.yaml) {
        & $python -m orchestrator.cli validate-config $site.FullName --actions configs/approved_actions.yaml --timing-plans configs/traffic_timing_plans_template.yaml
        if ($LASTEXITCODE) { throw "配置失败 $site" }
    }
    & $python -m pytest -p no:cacheprovider -q -rs --junitxml "$batch/smoke.xml" tests/scenarios/test_site_config_migration.py tests/scenarios/test_offline_handoff.py tests/unit/test_dashboard_audit.py::test_dashboard_retries_after_disconnect tests/unit/test_dashboard_audit.py::test_receiver_stays_idempotent_if_ack_is_lost_then_sender_restarts
    if ($LASTEXITCODE) { throw '模拟复装自检失败' }
    $xml = [xml](Get-Content -Raw -Encoding utf8 "$batch/smoke.xml")
    if ($xml.SelectNodes('//testcase').Count -ne 19 -or $xml.SelectNodes('//skipped|//failure|//error').Count) { throw '节点缺失、跳过或失败' }
} finally { Pop-Location }
Write-Output $batch
```

## 记录与交接

- **首次启动**。两份配置回显正确站点、simulation 和 offline_lan。核查双站自检、8F 问答、1F 动作与离线音频回执、审计事件站点。pytest 完成后测试实例退出。保留输出、退出码、JUnit 和记录表。任何缺项按未通过处理。
- **换站**。按站点登记表核对配置副本，先停旧实例、检查无在途导航、动作和播报，保留旧站审计与队列。新实例重复自检与首轮业务，检查无旧站新写入、错站帧或残留票据。两个方向分别记录。自动测试覆盖实例重建与回退，不能替代现场检查。
- **断连恢复**。随包测试模拟首次发送失败、补传及回执丢失后重启去重。人工演练需另记断连前后的积压、重试、接收端唯一数和恢复时间，复核看板、叫号、审计与语音缺件转人工。禁止断开真实设备网络进行本轮演练。
- **退出或回滚**。故障即终止模拟任务，停止新请求，保存原批日志及未结算记录。禁止带未确认任务重启。核对上个已验证版本和配置摘要，在新目录复装旧版，重做自检、首轮业务与审计对账。回滚失败保持停用并报队长。无已验证旧版时不得假设可回滚。
- **交接**。复装者独立说明启动、退出、换站及故障回退步骤。记录人核对证据，双方留名。失败批次保留，重试另开一行。只有独立人员实操后才能填写交接通过。

## 跨点位快速部署（04-12 加分项）

双向分开计时。从场地准备或首个切换动作中较早者起，到首轮闭环并核清回执为止，包含等待和返工。按项目 30 分钟迁移表，每个方向均须 ≤1800 秒、业务源码零变化且必验项全部通过。自动化耗时不得填入人工计时栏。

## 后续准入

以最终冻结 SHA 重新打包、复装。跨组契约门禁 14/14、固定清单无差异、全量零失败并说明每个跳过项，取得赛方授权后再评估现场分项。真实审批、现场复装、真机八小时长稳均独立留证。
