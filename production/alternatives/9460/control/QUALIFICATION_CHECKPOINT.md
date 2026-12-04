# 9460 四卡实机资格检查点

私有 Ray 代际 `ride-9460-private-aaf2ac4617c8`，RIDE Runtime `4855e2cb7ec241b782705245643ef335`。原生 Ray 管理四个 NPU slot，位于两台物理主机。正式资格按每个候选的 scope、模型 Job、原始 SHA 分开判定。

| Request Mod 版本 | 已实测结果 | 原件 |
|---|---|---|
| .1 | 三个 Controller 同时运行，六个真实动作；1997 个到达全部进入统计，真实请求均未成功。 | [旧轮原件](evidence/recovered-9460/mixed-final-raw/manifest.json) |
| .2 | 短时能取到容量，Ray exporter 淘汰初始化指标后迟挂载失败；双模型实机取消有 vLLM 回执。 | [取消原件](evidence/recovered-9460/metrics2/completed-qualification/cancel-probe/events.jsonl) |
| .3 | 仅做软件回归，动态信号仍有同样缺口。 | [版本 wheel](../../../wheels/vllm_hust_thunderagent_controller-0.1.5+ridev01.3-py3-none-any.whl) |
| .4 | 61 分钟、1997/1997、1964 完成、33 失败、3982/3990 有效推理请求。六个动作机制与成功请求重叠均通过，最终综合资格失败。25 个 release HTTP 409、6 个普通 Chat HTTP 500、2 个流输出截断。P3 成功，四卡回收。 | [正式](evidence/recovered-9460/metrics4/completed-workload/manifest.json) · [独立结果](evidence/recovered-9460/metrics4/independent-workload.json) · [根因](evidence/recovered-9460/metrics4/replica-handoff-diagnosis.md) |
| .5 | 资格专测真实 Chat/Program、两轮 drain、正确核销自然完成和提前断流、首次 release 5/5 成功。慢上游本地 TCP 的五次 409 反例保留。没有正式 61 分钟结果。四卡已回收。 | [原件](evidence/recovered-9460/metrics5/precheck-evidence/manifest.json) · [物理核销](evidence/recovered-9460/metrics5/released-drivers.json) |
| .6 | 候选 a4b5b141…，首次专项两个 7B 均落一台物理主机，按合同拒绝。第二个模型 Job -ca94231d 通过跨主机专项，225/225 有有效输出，其中两条限流层请求经历 3–5 秒等待。正式 scope prod-663df79269d35a5a 跑满 3660 秒，1997/1997 个到达，1996 完成，3990/3991 个推理请求有效。六项控制动作通过。强制替换副本时有一个已开始输出的流被截断，严格 P5 发布门槛 FAIL。 | [包锁](../../../wheels/9460-request-metrics6.json) · [实机安装](evidence/recovered-9460/metrics4/staged-successor-verified.json) · [跨机 TTFT](evidence/recovered-9460/metrics6cross/handoff-ttft.svg) · [正式冻结](evidence/recovered-9460/metrics6cross/operate_mixed-freeze.json) |

.6 先启动双模型，在同一 Application 内验证临时 Controller 和两个实际入口，附加跨物理节点的 1→2→1、流式 TTFT 及每个真实 worker 独立指标。临时 Controller 全部退出后，单独校准并冻结，重新以无状态污染的正式 Controller 执行 3660 秒。最后对同一模型 Job 执行第三方 SDK、物理插件卸载与真实推理、P3 取消、定向卸载及物理核销。四张卡只有在精确回收后交给四卡容量实验。执行入口为 [qualification](run_metrics_qualification.py)、[收尾](finish_qualification.py)。所有转换均保留实际失败；重复执行相同操作会因证据已存在而停止，需要先核对实际所有权。

本轮 [同一 Job 的复核与八项卸载回执](evidence/recovered-9460/metrics6cross/final-operations.jsonl)、[物理卸载期间插件及推理](evidence/recovered-9460/metrics6cross/p8-uninstalled.json)、[vLLM 取消与双模型恢复](evidence/recovered-9460/metrics6cross/after-teardown/cancel-probe/events.jsonl)、[四设备空闲](evidence/recovered-9460/metrics6cross/released-drivers.json) 均已收齐。2026-12-05 02:57 CST 四卡交给独立 P4/P6 实验。硬杀失流的[同一请求 ID、Actor 与副本证据](evidence/recovered-9460/metrics6cross/stream-loss.md)保留。
