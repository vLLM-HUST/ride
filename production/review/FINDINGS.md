# 候选版本独立审查

审查对象为 Core 0.3.5rc2，源提交 acb680d301fe2bb8330e895adb648246412779ac，Ray 2.60.0。生产 P4、P5、P8 仍须在冻结的候选版本、同一 Runtime 和真实模型上重新执行。第三方插件作者只使用公开 ride.sdk。验收程序另外使用 HTTP 和 Ray Dashboard 核对状态，未修改 Core 以实现插件。

## 独立插件

在清洁 Python 3.12 环境中安装实际 wheel，启动本机独占 Ray 和 RIDE。模型为 CPU mock。第三方插件在两个独立 Ray Jobs 中观察同一模型，未授权确认收到 HTTP 403，错误 Job 条件停止收到 HTTP 409。确认状态变化、动作回执重放及跨重启读回一致。物理卸载插件后，管理服务仍能列出已停止的 Job，并返回 AdapterNotInstalled。模型仍应答。见 [实际包与进程记录](evidence/rc2-uninstall/run.log)、[逐次请求回执](evidence/rc2-uninstall/events.jsonl)、[卸载后状态](evidence/rc2-uninstall/uninstall-readback.json) 与 [独立重算](evidence/rc2-audit.json)。

初版候选在物理移除插件后对历史资源返回 503，见 [初版卸载记录](evidence/rc1-uninstall/run.log)。此外旧管理端点没有生产写鉴权，旧停止路径缺少 Job 身份前置条件，Instance Actor 暴露的底层方法超出操作员契约。最终 Instance wheel 来自 a897f0a0e9d155560596978bace10bff466580f9，其真实 Ray Actor 元数据与 210 个软件测试分别见 [Actor 表面](evidence/instance-actor-surface.json) 和 [回归输出](evidence/instance-regression.log)。CPU 软件验证通过。本次独立验收未取得 GPU 模型的 P8 回执。

## 历史四卡数据

从原始请求、引擎读数、Serve access log 和事件时间戳重算。1→2→4→1 的 Ready 数量确有记录。通过单一 head 地址的 32 个请求全部落到同一副本，通过分布式代理的请求各落到四副本 4 次。KV cached tokens 依次为 16、352、0、352。持续负载跨度 3611.14 秒、225 轮，期间控制与故障事件数为零。普通 Chat 432 个请求中，高负载流式 P95 三次相对原生分别增加 5.90%、18.39%、26.93%。历史四卡数据支持引擎动作和模型部署，仍留下单入口容量、流式退化和持续负载动态操作三个独立问题。[逐次统计与原始输入哈希](evidence/prior-recomputed.json)

## 最终候选源码审查

1. KV 安全。在安装的 Ray 2.60.0 中，常规 ingress 支持自定义模型 server，ReplicaContext.replica_id.unique_id 对应短副本 ID。其 LLMServer._run_request 开启流式批处理时使用 Batcher.stream，关闭该流仅向后台读取任务发出 cancel。以实际安装包中未改动的 Batcher 类搭配可控延迟生成器运行，外层 aclose 返回后读任务仍未结束。[复核脚本](audit_guard.py) 和 [原始观测值](evidence/batcher-lifetime.json)。审查时 guarded_server 在外层关闭后即释放 GenerationGate，因此无法从 active=0 推出引擎已排空。须核验修复后的实际发布 wheel，以及取消请求期间真实引擎状态。这个软件级反例没有进行 GPU 故障注入。
2. 部署。在审查快照中 release.candidate 包含第三方工作流脚本，distributions 中只有官方插件。需要对 qualification capsule 中的独立插件安装及解释器路径留证。普通生产配置应继续显式选择启用的插件。
3. 长稳验收。在审查快照中 mixed.run 在启动时核验计划、trace、绑定和 calibration，mixed.audit 独立执行只比对 trace；有失败的 Program 时它能正常返回，并仅标注需要人工复核。应以正式冻结的哈希复核全套输入，关联逐个 Program 轮次与答案，对未解释失败阻断 PASS。操作跨越 arrival 到 last_token 只能证明有请求在途，如报告声称模型在该时刻正在生成，还应加入 first_token 或引擎侧记录。
4. 资源核销。observer 的 removed 读取服务自己的 removed.json，再到外层 Ray 检查全局 GPU 空闲总量。若要证明逐物理 GPU 清理，仍需把四份 GPU UUID、进程前后快照和本次运行的实际 PID 对上。已有固定数目空闲 GPU 单项不足以证明逐卡物理释放。

本节记录审查当时的实现和复现条件。后续补丁和实机结果应附其新版本与独立回执。

## 证据复核命令

从仓库根目录执行。第一个命令需要已有四卡原始数据。第三个命令需要安装 Ray 2.60.0 的 Python 环境。

```sh
python3 production/review/audit_prior.py
python3 production/review/audit_sdk.py production/review/evidence/rc2-uninstall
python3 production/review/audit_guard.py
```
完整独立构建、部署和定向卸载步骤见 [开发者路径](README.md)。
