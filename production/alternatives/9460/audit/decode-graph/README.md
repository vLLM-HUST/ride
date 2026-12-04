# 9460 Qwen2.5-0.5B 解码 ACLGraph 资格候选

当前代际四个 Pod 合计检查 381 个小于 15 MB 的 worker stderr 文件，14 个明确包含 Qwen2.5-0.5B 引擎初始化。全部记录 enforce_eager=True、cudagraph_mode=NONE。没有找到同一硬件及安装版本上该模型图执行成功的历史回执。仓库随附的 0.5B 调试指南使用 bfloat16，也没有这套 FP16 配置的测速或实际回放结果。[逐 worker 记录](worker-history.json) · [安装源码扫描](support.txt)

限定一个因素的诊断候选。保持原 0.5B 模型、float16、TP=1、max_model_len=2048、max_num_seqs=8、gpu_memory_utilization=0.35 及所有基准参数，仅配置解码 ACLGraph。与原 eager 基线分开记录候选、校准及使用的设备时间。

```json
{"enforce_eager": false, "compilation_config": {"cudagraph_mode": "FULL_DECODE_ONLY"}}
```

实际 worker 启动条件为 enforce_eager=False、有效编译模式 VLLM_COMPILE、有效图模式 FULL_DECODE_ONLY。ASCEND_LAUNCH_BLOCKING=1 与图模式不兼容。环境实读为 vLLM 0.23.0+empty、vllm-ascend 0.23.0.post1、torch-npu 2.10.0.post4、CANN compiler 与 OPP 9.1.0，设备驱动 26.1.1。图捕获需要额外内存，应记录该副本 capture 耗时、GiB、剩余引擎 KV 容量；捕获失败/OOM 保留原样。[源码、版本和捕获日志格式](installed.txt)

核查同一引擎 worker 的有效参数和 `Graph capturing finished in … secs, took … GiB`，并记录 `Replaying aclgraph` 与该副本真实生成、usage 和 SSE 末帧。INFO 一次性日志在 NPU replay 函数调用前，单条日志自身不能证明这次调用成功，也不能给出每条请求的 replay 次数。吞吐、TPOT 和 5s deadline 的改善只能通过固定负载正式比较确认。54–56ms/token 的当前解码速率仅指已有 eager 读回，未证明 CPU 调度是唯一瓶颈。[实际 replay 分支](replay.txt)

本次只读安装包及日志，没有发推理、启动 Ray Job 或修改实验。
