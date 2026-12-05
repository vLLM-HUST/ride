# RIDE v0.1.7 · 9460 双模型混跑实机验收

61 分钟正式窗口内，1,997 个任务全部取得终态，1,996 个完成。故障发生时，一个正在输出的 7B 副本被定向终止。限流层识别并持久化了这次未完成的请求，客户端仍丢失了该轮剩余的输出。**六个控制动作通过，P5.4 零业务失败门槛 FAIL。** [完整分母与控制动作](evidence/independent-workload.json) · [原始请求、任务与回执](evidence/completed-workload/manifest.json)

## 同一应用上的请求和控制

Ray 2.60.0 在两台宿主机的四张 Ascend NPU 上运行。两个模型使用同一应用 `ride-v01-9460-dual-qualification-metrics7-d8010000`。小模型为 Qwen2.5-0.5B，大模型为 Qwen2.5-7B。三种 Mod 在同一 Runtime 下运行。正式流量之前，144 条普通 Chat 的请求头、SSE、512 个输入及 128 个输出 token 均与实际 0.5B 副本访问逐条吻合。正式负载校准中，1 task/s 时 120/120 在 45 秒 SLO 内，2 task/s 时为 94/240。冻结后的混跑以 300 秒为一段，交替采用 0.3 和 0.8 task/s。45 秒用于事后判断 SLO。业务调用等待没有设置超时。[模型读回](evidence/model-ready.json) · [144 条原件](../recovery/generation3/graph7/trace144-receipt.json) · [冻结协议](evidence/completed-workload/mixed-plan.json)

| 项目 | .6 | .7 |
|---|---:|---:|
| 完成普通 Chat | 999 / 999 | 999 / 999 |
| 完成三轮 Program | 997 / 998 | 997 / 998 |
| 实际请求中的完整生成 | 3,990 / 3,991 | 3,990 / 3,991 |
| 业务故障后没有发出的计划轮次 | 2 | 2 |
| 正常返回流的 Chat TTFT P95 | 306.0 ms | 322.1 ms |
| 正常返回流的 Program 各轮 TTFT P95 | 307.1 ms | 318.9 ms |
| 断流后的 `unknown_requests`（API、SQLite 一致） | 0 | 1 |

两次使用同一份到达 trace，按 Program ID 和轮次配对。每个版本各运行一次，表中时延是成功请求的描述性统计，独立部署和动作期间的变化会影响它。[配对明细](evidence/paired6-7.json) · [逐轮审计](evidence/inspect_turns.json) · [.6 原账本](../study/mixed-evidence/metrics6cross-live-incomplete.json) · [.7 原账本](evidence/live-fault-ledger.json)

![同一负载下两个版本的失败任务数量、配对情况及发生时刻](evidence/paired6-7.svg)

执行顺序为请求排队与放行、扩容、主动 KV 重置、重启 KV Mod、终止一个模型副本、缩容。排队动作覆盖两项已到达任务，它们在放行后收到了首 token。扩容、KV 重置、Mod 重启和副本故障期间均有成功生成的流；逐动作账本另记跨越该动作的请求和输出区间。[动作与请求重叠](evidence/action-windows.json)

## 故障、取消与资源回收

`mixed-94319-1079-0` 的 HTTP 为 200，SSE 返回了首 token，随后缺少用量与结束标记。四处原生 Serve 日志的异常条目同时含该请求身份及被杀副本的 ActorDiedError。该 Program 释放成功，后两轮没有发出。全部 998 个 Program 均有 release 回执。[HTTP/SSE 审计](evidence/inspect_stream_ids.json) · [原生 Serve 日志逐字节核对](evidence/independent-ingress-fault.json)

正式窗口中，SSH 在第 18 分钟断开。首次客户端只导出了 546/1,997 个任务。三个随后提交的操作受同一正式 Job 持有的排他锁保护，均在执行前被拒绝。重新附接原 Job 后获得完整分母。P7 独立采样器的扩容时点退出 1，此时点的快照缺失；扩容动作本身有独立回执与实际副本读回。[首次部分导出](evidence/transport-interruption-at-18-minutes/independent-workload.json) · [锁冲突](evidence/transport-interruption-at-18-minutes/remote-jobs-after-ssh-close.json) · [同一 Job 终态](evidence/formal-terminal.json) · [8 次现场采样](evidence/p7-mixed-inspector.jsonl)

同一模型 Job 随后完成排队取消、真实流取消与原生引擎日志核对。独立 SDK 用新增插件的两代 Job 运行、停止、卸载，再从同一应用生成 16 个 token。结束时两个宿主机上的四张卡均无计算进程，管理 Job 按所有权协议保留给 P6。该阶段未发布生产标签。[取消与引擎回执](evidence/after-teardown/cancel-probe/events.jsonl) · [SDK 独立复核](evidence/independent-p8.json) · [插件卸载与生成](evidence/p8-uninstalled.json) · [四卡核销与交接](evidence/for-p6-owner.json)
