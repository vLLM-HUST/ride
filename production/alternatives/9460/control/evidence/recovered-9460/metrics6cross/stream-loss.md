# 注入副本故障后的流式请求

模型 Job 以 ca94231d 结尾，正式 workload 的输入 trace 与 .4 相同。程序 `mixed-94319-1079` 第一轮向限流层发出 `mixed-94319-1079-0`。HTTP 状态是 200，Ray 分配的请求标识为 `89ad2c3b-46d3-4263-88cb-e15af48e547f`，SSE 生成标识为 `chatcmpl-89ad2c3b-46d3-4263-88cb-e15af48e547f`。客户端在 +2101.025 秒收到首 token，在 +2102.229 秒收到最后一段内容。响应缺少 finish_reason、usage 和末帧，无法认为生成完成。

故障注入实际定向杀掉 `h0p5khfj`，Ray Actor 为 `251e765d2391e50910fd1ca20b000000`。下列现场观测将客户端中断和该副本直接关联起来。

- Serve Proxy 的 `proxy_10.244.2.26.log` 第 27066 行以此请求 UUID 开始，同一个错误记录含 ActorDiedError，第 27156 行记录同一被杀 Actor。
- 同一应用 OpenAiIngress 的 `replica_ride-v01-9460-dual-qualification-metrics6cross-5a000000_OpenAiIngress_m9h71pvd.log` 第 2978、3135 及 3292 行分别以此请求 UUID 开始。每个对应异常栈都含同一 ActorDiedError 和被杀 Actor。
- 模型 worker 日志找到了四个同时段成功请求的返回 UUID，未找到该截断请求。Ingress 和 Proxy 的错误栈提供了独立的请求级归因。

原始客户端及动作目标见 [model worker 读回](immediate-fault-correlation.json)。可按节点、日志路径、首行、记录行数及 SHA-256 复核异常栈。导出物仅含本实验的定位字段，原始日志保存在对应私有 Ray 节点。[Proxy 与 Ingress 行号及哈希](ingress-fault-entry-lines.json)

.6 的限流层将此类上游自然 EOF 错误记作已知结束，客户端按照真实收到的数据正确记作 incomplete。这个缺陷独立于流归因。公开过的部分生成不能由客户端重试安全续接；本轮没有重试、拼接或补造末帧。书面合同的逐请求归因得到满足，冻结发布联审的零失败条件仍然失败。
