# 9460 解码图执行资格

同一个 9460 工作区、同一 .6 限流层 wheel、同一模型权重、tokenizer 和设备分配。唯一引擎变量由 `ascend-decode-graph.json` 固定为 `enforce_eager=false` 及 `compilation_config.cudagraph_mode=FULL_DECODE_ONLY`。原速率序列、512 个输入 token、128 个生成 token、5 秒完成时间、三个重复均取自原始 `production/serving/protocol.json`。两个文件的 SHA 进入新候选。原 eager 证据保留在 `recovery/generation3/metrics6-qualification`。

先从已移交且无占用的四卡环境开始，重新获取管理 Runtime ID。若同一运行代际维护时更换了管理 Job，须使用新 Job 对应的 Runtime ID。

```sh
export RIDE_P6_CANDIDATE_LOCK=production/wheels/9460-request-metrics6.json
export RIDE_P6_ENGINE_PROFILE=production/alternatives/9460/study/ascend-decode-graph.json
study=production/alternatives/9460/study
# 仅在前一位操作者已交还空闲的专属四卡以后执行。generation 取本代际的实际 ID。
generation=ride-9460-private-aaf2ac4617c8
attempt=graphmetrics6a
state="$HOME/.local/state/ride/9460/$attempt"
python3 "$study/operate_graph_runtime.py" --expected-run "$generation" --release "$attempt" --state "$state"
runtime=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["runtime"])' "$state/ready.json")
python3 "$study/operate_variant.py" stage --expected-run "$generation" --expected-runtime "$runtime"
python3 "$study/operate_variant.py" submit --expected-run "$generation" --expected-runtime "$runtime"
python3 "$study/operate_shadow.py" submit --expected-run "$generation" --expected-runtime "$runtime"
python3 "$study/operate_variant.py" handoff --expected-run "$generation" --expected-runtime "$runtime"
```

新候选先拉起纯原生 Ray LLMServer 的临时探针，对实际 Actor 读取模式、capture sizes 与源类，发送真正的普通和流式请求，在同一副本取 capture 与 replay 证据，定向卸载并核对四张卡的驱动进程。该步骤通过后，主流程重新绑定模型，独立校准两种 stock 代理、验证限流层、再执行原生主校准和冻结。安装包与参数设置独立于验收结论。若型号不支持、图未执行或原门槛下无法冻结，保留原始失败。

该探针通过 Ray 原生启动和原生图执行。原生 NPU 代码在 `/vllm-workspace/vllm-ascend/vllm_ascend/platform.py`，当前镜像内文件 SHA-256 为 `30c75952f784c4d047d7202dd7f68c8fc7c22bb975853a5048fb51ffcbe1f2a8`。已在原生 eager 副本内核验 `graph_mode=NONE`、`compilation_mode=NONE`、`capture_sizes=[]`。新图运行的结果由该候选目录的真实回执给出。

可在纯原生探针结束后用下列命令导出实际的 Actor/Worker 身份、捕获与重放日志位置、两个请求以及运行前后物理设备记录。每个文件在工作区和本地独立做 SHA-256；首次失败的部分记录也可以导出。

```sh
python3 "$study/collect_graph_probe.py" "$state/stock-graph-probe" --expected-run "$generation" --expected-runtime "$runtime"
```

本机可独立读取已复制完成的窗口。以下命令核对每个窗口七个文件的哈希、实际到达、完成流、服务端分流与前后副本身份。JSON 分列校准、主对照和附加 stock 窗口；进行中的窗口在七个原件收齐后计入。最终容量、同种子配对性能和资源成本以正式审计为准。

```sh
python3.12 production/alternatives/9460/study/window_progress.py production/alternatives/9460/recovery/generation3/graph6/window-originals
```
