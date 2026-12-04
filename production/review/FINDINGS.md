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

## Guard 和 PrefixCopy 的 rc3 复核

使用已安装的 0.1.2rc3 Mod wheel，以同一可中断 CPU 生成器测试取消的位置。显式调用外层 aclose，然后再取消关闭任务时，Guard 持有一份租约，直至清理完成。正在等待下一个 token 时连续取消两次，第一次取消进入引擎生成器的 finally，第二次取消中断这段异步清理。此时已有生成器的 aclose 可以正常返回，Guard 读到 active=0 并允许 reset，清理完成标志始终为假。后一组是 rc3 的软件反例。复现命令为 `python production/review/audit_rc3_cancel.py`。[原始结果](evidence/rc3-cancellation.json)

Ray 2.60.0 的 LLMServer.chat 经 _run_request 获取 engine.chat 异步生成器，可选 Batcher 在 _run_request 创建。rc3 禁用该 Batcher，在 Guard 内把每个 SSE 字符串封装为单元素列表以适配 ingress。VLLMEngine.chat 内部又通过 async for 消费 OpenAI serving 返回的 chat_response。代码没有在这个循环中显式 await 子生成器的 aclose，也没有等待独立的 vLLM RPC 终止回执；因此只有实际引擎状态读回能判定 GPU 上请求是否已经排空。两次取消的负例定位到 Python 上层资源生命周期。其 GPU 影响待实测。

单独安装锁定的 KVController 0.1.4、Core 0.3.5rc2 与 Mod 0.1.2rc3。Wire fixture 只替代 LMCache HTTP 对端，PrefixCopy、LMCacheProvider、KVController 和 Journal 均执行发布 wheel 中的实现。正例核验复制前目标覆盖为零、源保留与目标增加到 256 tokens。两次假回执分别遗漏目标和清除源，均留下 UNKNOWN、无已完成操作。另三项分别让目标 Actor 更换、源覆盖不足或 worker 不健康，三者均没有调用 move。六项测试通过。[命令和逐项结果](evidence/rc3-prefix-tests.log) · [测试源码](../operations/test_prefix_backend.py)。首次 fixture 把路径对象直接写进本应为 JSON 的配置，已改为字符串，旧失败记录保留。此项软件验证不提供 P2P 传输或 GPU 性能证据；若目标在操作前已经完全覆盖，不能用后续相等的命中数证明新增容量。

## rc4 对 rc3 反例的复核

安装锁定 wheel 0.1.2rc4（SHA256 07bc92f4da675cb2064db0074a9d8d42fd85af0b799fad8b071d8e08f1f36d3e），从同一独立解释器运行 `python production/review/audit_rc4_fence.py`。上版的双取消反例中，底层 fixture 清理仍被打断，active 最终为零，但本次 reset 被拒绝。正常穷尽、主动提前关闭、迭代异常、打开流异常四条路径也分别核验。后三条均保持拒绝 reset，随后健康流依然能正常完成，成功推理后仍不能解除该限制。新建 Guard 对象允许维护。本次核验属于 Python 流边界的软件级安全测试；真实 Serve 替换、GPU 服务持续性和 RPC 排空仍需正式环境读回。[原始逐项读数](evidence/rc4-fence.json) · [rc4 复制回归](evidence/rc4-prefix-tests.log)

## P3 断流验收入口

在目标服务以 dual 形态 Ready 后运行。脚本会核对该运行的模型 URL、Dashboard、GCS、Application、模型 Job 和 Ready 副本。它只使用本次生成的无敏感内容请求，业务调用均为 timeout=None。首次流式请求读到正文、尚未收到 finish_reason 时关闭 HTTP 响应，再让两个模型各完成一次流式和一次非流式请求，并检查不存在的模型 ID 被拒绝。在各个已绑定模型副本的节点读取该副本 PID/ID 对应的日志，给候选引擎中止日志保存源文件、行号、请求 ID 和原始行 SHA256；不会导出共享日志的前后文或凭据。

```sh
python production/deployment/check.py "$STATE" --expected-run "$RUN" --tool cancel_probe --operation p3-cancel -- --output p3-cancel
```

原始响应和检查记录保存在本次运行的 results/p3-cancel/events.jsonl。通过需要一个真实报告 Aborted request(s) 的 vLLM 源日志，并与实际 SSE 的请求 ID 精确关联。上游 async_llm.py 的日志点在 await engine_core.abort_requests_async 后，input_processor.py 对外部 ID 的内部转换可附加八位随机后缀。仅记录客户端取消、Ray HTTP disconnect、聚合计数或未匹配请求的日志均无法通过。物理 GPU 工作是否瞬间停止仍需设备侧观测。引擎关闭请求日志、日志轮换或格式不受支持时，保留缺失结果并返回非零。[上游引擎 abort](https://github.com/vllm-project/vllm/blob/d2125ea68/vllm/v1/engine/async_llm.py#L876-L887) · [引擎请求标识](https://github.com/vllm-project/vllm/blob/d2125ea68/vllm/v1/engine/input_processor.py#L330-L337)

本地两个用例验证暴露无秘密的记录选择、近似 ID 拒绝和实际回环 HTTP/SSE 帧处理。回环服务使用人工构造响应，本次未在目标 GPU 运行 P3。[本地结果](evidence/p3-cancel-tests.log) · [实现](../serving/cancel_probe.py)
