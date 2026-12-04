# 9460 混合 Program/Chat 验收

`operate_mixed.py` 只在绑定的 `admin/myc-ride-prod-260` 私有 Ray 2.60 集群操作。运行资格测试前，以三 Mod 模式创建 RIDE 托管的 `ride-v01-9460-dual-qualification`，确认它在同一 Runtime 内运行 7B 流量模型及 0.5B guarded KV 模型。正式运行要求该 Application 独占当前私有 Serve 集群，校准时没有运行中的 Mod。清理操作需要以前的管理记录，并用精确的 Runtime、模型和 Mod Job ID 验证归属。

从运行回执取得私有 generation、Runtime ID 和模型提交 Job ID。以下命令从参考仓库根目录运行。每个 operation ID 在其 generation 内幂等，重试使用原 ID。一次采样窗口或动作已经开始后，原始文件拒绝覆盖。

```sh
tool=production/alternatives/9460/study/operate_mixed.py
mixed() {
  action=$1
  shift
  python3 "$tool" "$action" --expected-run "$GEN" --expected-runtime "$RUNTIME" \
    --expected-model-job "$MODEL_JOB" --operation "mixed-$action" "$@"
}
mixed check
mixed calibrate
mixed setup
mixed freeze
# 使用 freeze 回执的 result.seal 设置 SEAL。
mixed run --manifest-sha256 "$SEAL"
mixed audit --manifest-sha256 "$SEAL"
mixed remove
```

`check` 只核对正式目标并准备本轮私有证据目录。每个后续阶段复核当前私有 Ray、RIDE 记录、模型 Job、实际 Serve Application/Deployment、部署配置和四个 Pod 的模型清单。真实 7B tokenizer 从部署配置解析，其文件和历史锁逐项比对。Kubernetes 的四个 Pod 绑定到 Ray 节点，并通过 `npu-smi`、PCI 地址、主机和 Ascend SoC 复核物理设备。正式 trace 与校准目录固定同一模型、硬件和运行身份。

每个控制动作同时保留 Ray 可用 NPU 数量和两个模型全部 Ready 副本的 Actor 与节点身份。扩/缩容必须分别产生一张实际设备的预留/释放；模型副本故障必须发生真实 Actor 替换。观测被其他任务占用、设备成员变化或引擎计数器不可用，都使验收失败。整个 workload 的到达、期限、校准档位、3,660 秒混跑和六项操作沿用原冻结协议。A6000 独立使用已有 GPU 路径。

[只读现场](mixed-evidence/readonly-snapshot.json) 记录了本次软件交付时的实际部署和四个 Ray 节点。该快照中三 Mod 资格版服务尚未创建，本次没有向模型发起压测、操作 Controller、注入故障或计入实机通过。

### 资格模型的 KV 计数路径

已部署的 `ride-v01-9460-dual-qualification-acl1-22000000` 完成真实生成，但守护副本的 `prefix_cache_counters` 返回 UNSUPPORTED。查看该环境实际安装源码，`log_engine_metrics=True` 使 Ray 传入 `RayPrometheusStatLogger`。vLLM 检测到该自定义 logger 后跳过默认 Prometheus logger，缓存命中与查询通过 `ray.util.metrics.Counter` 输出。守护副本读取的是该进程的 `prometheus_client.REGISTRY`，所以这两条路径没有接上。此前受控启动失败及资格模型的实机结果均保留。[部署读回](../control/evidence/qualification-acl1-readback.json) · [安装源码路径、摘要及行号](mixed-evidence/installed-kv-metrics.json)

更新后的资格模型使用 `log_engine_metrics=False` 和 `engine_kwargs.disable_log_stats=False`。vLLM 在同一副本中注册原生前缀缓存命中与查询计数器。验收绑定实际 Model Job 唯一拥有的版本化服务，同时核对 Application ID、路由、模型和副本。必须在新部署中重新取到真实计数及 warm → reset → cold → warm 的变化，才能判定 KV 门槛通过。旧应用的 UNSUPPORTED 记录保留。

### 从原始正式窗口独立复算

以下命令使用 Python 3.12 从仓库根目录执行。前六项读取本地归档，绘图需要 Matplotlib。最后一项同时读取卸载前后归档、第三方 SDK 回执及四卡物理核销。归档应保留失败和中止任务。退出状态 2 表示相应审计发现不满足门槛的记录。

```bash
study=production/alternatives/9460/study
evidence=production/alternatives/9460/control/evidence/recovered-9460
previous="$evidence/metrics4/completed-workload"
candidate="$evidence/metrics6cross/completed-workload"
seal=$(jq -er .result.seal "$evidence/metrics6cross/operate_mixed-freeze.json")

python3.12 "$study/inspect_turns.py" "$candidate" --manifest-sha256 "$seal"
python3.12 "$study/inspect_stream_ids.py" "$candidate" --manifest-sha256 "$seal"
python3.12 "$study/inspect_action_windows.py" "$candidate" "$seal"
python3.12 "$study/inspect_mixed.py" "$candidate" --manifest-sha256 "$seal"
python3.12 "$study/compare_mixed_reliability.py" "$previous" "$candidate"
python3.12 "$study/plot_mixed_comparison.py" "$previous" "$candidate" /tmp/ride-paired-reliability.svg
python3.12 "$study/join_final_identity.py" "$evidence/metrics6cross" production/wheels/9460-request-metrics6.json
```

同一轮内可以用返回的 HTTP ID 将客户端流、Serve Proxy 和推理入口日志关联起来。跨版本使用冻结的 Program ID 和轮次配对。两个窗口各运行一次，可回答同一工作负载发生了哪些不同的失败。策略的吞吐和成本收益另按 P6 的独立重复实验验收。
