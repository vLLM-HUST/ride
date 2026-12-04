# 9460 四卡 Request 指标候选交接

在仓库根目录执行。Ray Dashboard 属于本次专用工作区的内层 Ray 2.60.0。外层 Ray 和平台服务保持运行。

```sh
export RIDE_P6_CANDIDATE_LOCK=production/wheels/9460-request-geometry3.json
operator=production/alternatives/9460/study/operate_variant.py
generation=ride-9460-private-aaf2ac4617c8
runtime=4855e2cb7ec241b782705245643ef335
python3 "$operator" status --expected-run "$generation" --expected-runtime "$runtime"
```

首次部署时用同一命令的 `stage` 和 `submit` 子命令。等待期间 Job 只观察本次实验的交接文件，不访问模型或占用 NPU。本次资格任务的唯一 Job 名写于 `recovery/generation3/geometry3-p6-submit.json`。候选 wheel 内 Python 文件逐个与私有安装目录校验。各实验组使用相同模型和引擎计数配置。原工作负载和阈值保存在 `production/serving/protocol.json`。

负责双模型资格的人确认收尾后，由四卡实验执行者按同目录 P4_MECHANISM.md 运行独立 P4 的 `handoff`。P4 审计、流式排空和定向释放成功后，P4 Job 写入 P6 的交接回执。P6 启动时再次读回实际 Runtime、Serve 应用、模型 Job、Controller Job 和四张卡的 Ray 可用资源。仍有其他工作区服务时拒绝接手。后续 Ray Job 自动启动原生模型生成两次真实响应，固定模型与环境，定向停止该模型，等待至少 120 秒后首次挂载 Request Mod，实测其两次引擎读回、缓存容量和真实 Chat，再定向重建自有副本，核对新进程、引擎几何及再次生成；通过后才进行原生独立校准、冻结和正式采样。每次切换应用都检查独占设备及其 PID。

`status` 的 `bound` 表示原生环境已绑定。正式窗进度在候选目录 `p6-study/<generation>/orchestration/checkpoint.json`；可继续用仓库的 `operate_matrix.py status` 指定 `--expected-binding`、`--calibration-scope` 和候选对应的 `--attempt metrics-3fd24a82ba`，以及同一环境变量。遇到 `ERROR` 须保存原始失败数据，核对运行身份，再决定如何恢复。不能用新候选覆盖旧窗口。实际达到的阶段以 Jobs API 和持久回执为准。
