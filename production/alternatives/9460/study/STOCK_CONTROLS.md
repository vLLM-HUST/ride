# 9460 stock Ray Serve 对照

正式 P6 首批 324 个窗口使用相同引擎设置及只读几何采集组件。其中 ray-default 原生构建并管理 Serve Application，调优代理配置为 `RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING=0`。实际进程和每个应用已初始化的 `DeploymentHandle.init_options._prefer_local_routing` 都需要读回。

主序列之前，两种 stock 代理先按同一原生校准规则递增到达率，达到首个不可持续点即结束该梯度。所有原始输入和失败另外保存。

附加对照在 324 窗完成、模型回收后使用原生 `ray.llm._internal.serve.core.server.llm_server.LLMServer`。每种代理配置完整重放冻结 manifest 中同一组 81 个 ray-default 窗口。调优 stock 使用 0，上游默认 stock 使用 1，各有三次重复、三个容量和九个到达率。无 Mod、单入口、相同模型权重和 tokenizer。所有配置保持相同的引擎日志计数器开关。两种 stock 对照共享同一原生模型配置与同一入口，实验保留服务端 access log、实际输入序列核对、Replica/NPU 和原始失败。观察组件的独立影响由调优 stock 对相同代理设置的 instrumented native 判定。代理设置的影响由两个 stock 对照判定。

切换前必须核对工作区、内层 GCS、管理 Runtime，以及模型和 Controller 都已退出。控制命令只重建这个专属 Serve 的 Controller 和代理，应用和四卡冲突会拒绝切换。Serve Controller 通过公开 `controller_options.runtime_env.env_vars` 接受模式。读回需同时证明代理进程环境、Ray 常量、入口 handle 以及实际模型类。单独的设置值不足以证明运行模式。完成后恢复调优代理并执行独立读回。

```sh
export RIDE_P6_CANDIDATE_LOCK=production/wheels/9460-request-metrics6.json
python3 production/alternatives/9460/study/operate_shadow.py status \
  --expected-run ride-9460-private-aaf2ac4617c8 \
  --expected-runtime 4855e2cb7ec241b782705245643ef335
```

同一入口的 `submit` 只创建本候选的单次 Ray Job。没有完成的窗口仍为 NOT RUN。历史读回位于 `recovery/generation3/live-proxy-mode0.json`、`live-stock-server-class.json` 及 `registry4-class-audit.json`。

完整结果可用 `collect_stock.py DESTINATION --expected-run "$generation" --expected-runtime "$runtime"` 复核并导出。该入口在服务器从原始请求、Serve access 和设备记录独立重算 162 个配对窗口，再在本地校验每个公开文件的 SHA-256，凭据与运行数据库排除在导出范围外。

将专属 Job 的原始提交回执传给 `collect_stock.py --wait-for metrics6-stock-submit.json` 可在测量期间使用同一 Job 和源码标识观察进度。Job 成功后导出完整审计包，失败时保留观察记录。
