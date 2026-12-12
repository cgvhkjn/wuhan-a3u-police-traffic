# 压测和大厅验收判读

- 周期检查点均为 `running`，包括最后一次结算前的快照。只使用终态报告，确认命令退出码为 0、`run_status=completed`、已完成全部周期且 `in_progress_cycle=null`。
- 演练触发符合计划时，仍须确认停止回执。回执失败、缺失或异常时终止压测并执行清理。核对 `abort_reason`、`failure_notes` 和 `shutdown_status`，补停成功也不计为演练通过。
- 结合大厅服务运行 `PYTHONPATH=src python -m tests.scenarios.check_hall_service --demo` 验证演示库。验收时改用 `--kb-dir 审核库目录`。服务缺失、知识库为空或题目未达标时退出非零。场景桩和演示库成绩不能代替实际审核库的结果，关键词检查还需人工核对答复内容。
