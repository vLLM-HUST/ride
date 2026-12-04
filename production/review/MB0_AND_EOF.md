# 9455 MB0 历史长尾与 9460 流式请求核销

## MB0 的 30–45 秒发生在哪里

9455 上 tm1、tm2、tm4 三个目标各跑一个重复。两轮共 72 个批次、864 次请求，每一对都匹配 trace SHA、任务 ID 和到达时间。成功请求的输入输出分别为 512、128 tokens。以下时长是客户端 dispatch 到 end 的最大值。

| 每轮 144 个请求/臂 | 原版最大秒 | 原版 ≥30 秒 | 修后最大秒 | 修后 ≥30 秒 |
|---|---:|---:|---:|---:|
| 原生 vLLM | 2.625 | 0 | 2.577 | 0 |
| Ray Serve 默认 | 2.537 | 0 | 2.733 | 0 |
| RIDE 管理的模型 | 44.684 | 17 | 2.715 | 0 |

17 个异常集中在每个托管模型首次运行的批次。全部 17 个能按同应用、同一请求 ID 匹配 LLMServer 的 CALL，持续 1.759–8.335 秒；其中 14 个还能匹配模型应用的 OpenAiIngress POST，持续 30.335–44.669 秒。以 tm1 的 mb0-451200-0 为例，客户端 39.272 秒，Ingress 39.266 秒，LLMServer 1.797 秒。主要延时在引擎 CALL 计时区间外。[原始日志第 517、519 行](../../acceptance/runs/v01-four-9455/ride-v01-mb0-formal-tm1.log#L517)

原压测在 SDK 报告 ready 后立即放量。Core 0.3.4+ridev01.3 的探针只检查模型目录，能在目标副本仍未满足 Serve 就绪条件时放行。0.3.4+ridev01.7 开始核验路由和应用名唯一、应用 RUNNING、每个 Deployment HEALTHY 且有 RUNNING 副本，再校验模型目录。生产 Core 0.3.5rc2 wheel 保留了这条调用链。同一冻结负载在改动后重跑，三个托管部署都没有再次出现 30 秒长尾。旧日志未保存逐秒 Dashboard 快照；无法进一步把全部等待精确拆成模型加载、调度或首次路由时间。整轮更换了 Core wheel，不能断言其他改动对相对开销的影响为零。[实际启动门禁](../../acceptance/runs/v01-four-9455/mb0_arms.py#L23) · [现行 Core 探针](../../src/ride/serve_model.py#L67)

高负载流式请求仍有负例。修后同机配对的 RIDE 相对默认 Ray Serve 的端到端 P95 分别高 5.90%、18.39%、26.93%，中位高 18.39%。这里按冻结口径使用预定到达时间到结束计时。历史 MB0 支持 9455 条件下的冷启动回归判断；9460 最终候选的普通 Chat 完整性能判定仍需其自身 P6。[逐批次、时延计时与源 SHA](evidence/mb0-and-eof-audit.json)

## 0.3.5rc2 是否带有 P5 流核销修复

Core 与限流层是两个独立包。Core 0.3.5rc2 默认组合锁限流层 .1；9460 已部署的特定组合通过独立清单锁 .6。实际 .6 wheel 内 requests.py 对自然 EOF 采用 exhausted 分支。对成功 HTTP 的 OpenAI SSE，后继源提交 e83d6ff 改为须观察终止事件。原始隔离实验中，提前断开在旧包/后继源码都记 unknown=1，正常结束均为 0，自然 EOF 缺终止事件则从 0 修正为 1。HTTP 读回与持久化存储相符。[默认组合](../candidate-lock.json) · [9460 实际组合](../wheels/9460-request-metrics6.json) · [隔离实验原件](../alternatives/9460/study/mixed-evidence/metrics6-eof-regression.json)

e83d6ff 源码元数据仍为 0.1.5+ridev01.6，模块 SHA 已和同名锁定轮子不同。现行清单能复部署正式测试过的旧包，会保留该缺陷。要交付修复版，须使用新版本号、独立 wheel SHA、明确平台包锁，重新验正常／早断／缺终止帧，并执行实机故障验收。源码修复只纠正未知请求记账。已经输出部分 token 后被杀的副本仍会令客户端收不到完整输出；冻结发布联审要求零失败，本次仍 FAIL。[强制替换的一条实际截断流](../alternatives/9460/control/evidence/recovered-9460/metrics6cross/stream-loss.md)

离线复算命令从参考仓库根目录执行，将实际限流层仓库路径作为参数，无需连接集群。

```sh
python3 production/review/audit_mb0_and_eof.py /path/to/request-throttling-controller
```
