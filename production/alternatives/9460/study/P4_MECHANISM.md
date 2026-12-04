# Instance Controller 四卡独立机制验收

在专属代际 `ride-9460-private-aaf2ac4617c8` 和 Runtime `4855e2cb7ec241b782705245643ef335` 中，先结束并核销双模型资格的全部服务，再开启这一序列。四张实际 Ascend 910B2 分布于两台物理主机。

固定序列使用 RIDE SDK 部署一个 Qwen2.5-0.5B-Instruct，注册具名 Instance Controller，依次请求 1、2、4、1 个 Ready 副本。每个点对比实际 Serve epoch、Replica ID、Actor ID、PID、Ray node ID 与该节点的 NPU PCI 地址和驱动进程表。

四副本时从同一 OpenAI endpoint 同时发送 16 个 stream，每个请求使用独立 request ID、512 个输出 token、`ignore_eos=true`。客户端等待无业务超时。观测到至少八个已产生内容的请求后，通过 Instance Actor 发出 4→1，收集每条流的首 token、终止时间、`[DONE]` 和真实 usage。脚本在 180 秒观测期限结束后也会记录现场。独立脚本要求四个副本均有匹配的服务端 access log，且至少一条已在退出副本上进行的流在缩容动作确认后完整结束。Done 只代表请求级排空。本测试没有 Program 级排空接口。

```sh
export RIDE_P6_CANDIDATE_LOCK=production/wheels/9460-request-registry4.json
operator=production/alternatives/9460/study/operate_p4.py
generation=ride-9460-private-aaf2ac4617c8
runtime=4855e2cb7ec241b782705245643ef335
python3 "$operator" status --attempt registry4 --expected-run "$generation" --expected-runtime "$runtime"
```

使用同一命令的 `submit` 创建该 Job，`handoff` 在前序工作归还后开启验收，`export` 导出公开原始记录。独立审计读取实际回执、原始日志、请求和设备表，完整完成后才将四卡交给 P6。P4 全部数据为独立机制证据，正式 P6 排列及 workload 均保持原冻结协议。
