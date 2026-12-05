# .7 资格协议

目标 wheel SHA-256 为 `3f0983558847059fbb4156ff06d1c3a86aa590f6775f3249cab8ab8483fa7234`。正式基线仍包含此前 .6 的实际反例，.7 启用另一套管理 Job、模型部署和实验凭据。

1. 同一 9460 私有 Ray 2.60.0 的同一双模型应用。保持 Qwen2.5-0.5B 的缓存防护和 Qwen2.5-7B 的引擎资源读回。三个真实策略 Mod 同时注册，具名工作区内只允许一位负载执行者。
2. 在独立资格 fixture 上，通过限流层向 0.5B 发送 144 条输入/输出目标 512/128 的普通流式 Chat。每个请求携带独立 X-Request-ID。从真实 OpenAI 最后帧、终止标记、usage、Serve Replica 日志核对 144 个身份及实际生成。该项由 P6 负责人执行并交还；不足 144 条或日志缺失保留。
3. 在同一个 fixture 中，对真实 7B 唯一 Ready 副本执行一次已授权的精确故障注入。先核对应用、deployment、Ray actor/worker/node 和运行版本，再从客户端得到真实首 token 后只杀该 actor。收完整客户端读回，记录错误、完成原因、usage 及 SSE 终止标记，读取限流层 API 与 SQLite 不确定请求计数。半条流必须仍是业务失败，计数恰从 0 增至 1。新 Ready 副本必须有不同 actor 并完成新请求。此前 .6 的一个失败保留。恢复与观测的期限只限运维轮询，业务 HTTP 不设超时。
4. 使用同一双模型、不同 Controller 标识和全新状态运行既有 mixed calibration、冻结及 61 分钟正式 P5，保持原六动作、请求分母和零失败门槛。同应用运行 P8 独立 SDK、取消和卸载复核。实测失败如实保留，专项账本通过不表示正式长稳通过。
5. 在明确交还资源后启动新的 P6 全量校准。最终启动安全默认的 .7 团队服务由后续 P6 精确终态与持卡人交接决定。单次可靠性资格不建立性能增益。

## 运行身份与恢复

独立执行者交回的 144 条请求绑定源文件保存在 `evidence/trace-window-returned.json`，摘要来自 `generation3/graph7/trace144-receipt.json`。四卡资格的模型 Job、管理 Job 和 Runtime 分别读取 `evidence/model-start.json` 与 `evidence/manager2.json`。每个阶段沿用同一模型 Job。冻结的 SHA-256 在 `evidence/freeze.json`。下列命令须在仓库根目录执行。

```sh
BASE=production/alternatives/9460/qualification7
EVIDENCE="$BASE/evidence"
HANDOFF="$EVIDENCE/trace-window-returned.json"
python3.12 "$BASE/continue_qualification.py" "$EVIDENCE" --trace-handoff-file "$HANDOFF" \
  --accepted-sha256 "$(shasum -a 256 "$HANDOFF" | cut -d' ' -f1)"
```

当前阶段状态从 `qualification-commands.jsonl`、阶段的 `.exit`、已提交 Ray Job 和 Serve Dashboard 共同核对。恢复前确认原协调进程已经退出，避免两个协调进程同时写证据。若 `finish` 中途失败，先核对 `final-operations.jsonl` 和实际登记的 Job，再处理缺失的子步骤。每个业务失败均保留。

`return_window.py` 在 61 分钟正式原件、SDK 两代实机状态、两模型退役和四卡物理原件齐备后，重新读取管理面与 Ray Job 列表。仅保留同一管理 Job 及两项获授权的零卡等待 Job；数据一致后原子发布 `for-p6-owner.json`。P6 持卡人通过 `study/publish_graph7.py` 独立复核并获得四卡。最后的双模型授权服务以 P6 持卡人确认的、已归档的 `graph7/final-handoff.json` SHA-256 为输入，运行方法见 [发布指南](../release/README.md)。

本次第一次等待正式窗口时，SSH 在第 18 分钟由远端断开。首次导出只含 546/1997 个任务。它保留在 `evidence/transport-interruption-at-18-minutes/`。当时同一个 Ray Job 仍是 RUNNING，由该 Job 持有的 `qualification.lock` 拒绝了提前发起的三个后续操作。错误栈为 `fcntl.flock(LOCK_EX|LOCK_NB)` 返回 EAGAIN。恢复走同一个正式 Job，原先的客户端和 trace 继续运行。处理该已归档的中断时，上一条恢复命令额外传入 `--post-run-attempt reconnect`，为待执行的审计和卸载使用新的操作 ID。外部观察器同时检查 Job 的实际 generation、模型 Job、Runtime、事件 ID 和 workload seal；只有该 Job 的 Ray Dashboard 状态进入终态，才准许进入审计和资源回收。
