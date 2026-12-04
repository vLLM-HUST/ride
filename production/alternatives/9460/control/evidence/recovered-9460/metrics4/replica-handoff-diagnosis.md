# 真实副本替换期间的普通 Chat 失败

在一个服务两个模型的 Ray Serve Application 上，外部伸缩目标为两个 7B 副本，限流层负责普通 Chat 及 Program。冻结负载在运行第 2,100 秒注入一次真实 7B 副本故障。

| 时段 | Ray 与引擎读回 | 客户端观察 |
|---|---|---|
| +2101.37、+2101.38 秒 | 故障注入后两个原 7B 副本一度仍显示 RUNNING。 | 两个已经发出的 Program 流缺少输出、usage 或终止帧。现有逐请求日志无法定位这两条请求落在哪个 Actor。 |
| +2136 至 +2254 秒 | 旧副本 e7vzn7aa 持续 RUNNING，新副本 fyttwor1 处于 STARTING。旧副本四个引擎指标完整，限流层健康。 | 后续成功请求继续完成。 |
| +2255 至 +2262 秒 | fyttwor1 转 RUNNING，最初没有导出任何引擎指标；旧副本四项完整且实际运行请求量为 2 或 6。限流层先报告抓取过程成员变化，再报告新 worker 缺少采样时间戳。 | 三个普通 Chat 首轮 HTTP 500，均无首 token。请求 ID 分别为 mixed-94319-1204-0、mixed-94319-1206-0、mixed-94319-1208-0。 |
| +2263 秒后 | 同一应用、两个副本各有四项真实计数；限流层恢复健康。 | 客户端恢复从同一限流层获得输出。 |
| +2822 至 +2826 秒 | 缩容时旧副本先 STOPPING 后消失，另一副本完整。 | 这次缩容读回一直显示限流层健康。 |

首个复现窗口的旧副本位于 10.244.0.32，新副本位于 10.244.2.26。每个 worker 的独立样本与原始请求分列于 [sources](handoff-observed-sources.jsonl) 和 [traffic](handoff-observed-traffic.json)。部分早期诊断脚本读取 STARTING 副本未分配的 actor_id 时失败，对应原始错误保留在 transition-readiness-auth.jsonl。补充观测覆盖了新副本转 RUNNING 的全部八秒。

限流层旧版本在任意一个 Ready replica 缺少计数时将整个逻辑模型判为不健康；普通 Chat 的 least-inflight 路由随后抛出 ValueError。候选 .6 将这种有完整旧副本读回、有同一应用版本、仅新副本暂时缺少指标的状态称为 WAITING_FOR_NEW_REPLICA_METRICS。等待期间不放行，不阻塞其他协程，客户端退出即核减等待。30 秒为引擎遥测的有效期，超过后返回显式不可用诊断；业务生成 timeout 仍禁用。两次跨连接 release 的正确性是单独修复。

软件真实 TCP 断开回归与旧接口兼容检查见 [定向测试](next-candidate-regression.log) 和 [56 项回归](request-regression-suite.log)。.6 实机判定在独立的 metrics6 目录生成。普通请求在原副本崩溃时已经收到的部分流，仍需独立核对。
