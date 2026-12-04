# 单入口容量、框架开销与动态长稳

验收限定团队独占的 9455 兼容环境。原始四卡运行审计在 [historical.json](historical.json)。重新执行 `python3 production/serving/legacy_audit.py` 从各节点的 Serve 访问行和客户端请求记录复算。head 的 32 个请求全部落到一个副本。三次高负载流式 P95 变化为 +5.90%、+18.39%、+26.93%。三台机器从第一个内容块到 HTTP 完成的每输出 token 时长也都增加。历史记录缺少最后一个内容块的独立时间戳，无法从该观测定位为 GPU 解码变慢。

## 路由候选

Ray 2.60 的 HTTP proxy 首次创建 DeploymentHandle 时读取本地节点优先设置。容量 profile 只在本轮专属集群启动前注入 `RAY_SERVE_PROXY_PREFER_LOCAL_NODE_ROUTING=0`。Ray 自带测试在 head 单入口验证了关闭偏好后可触达两个 CPU 副本。[Ray 2.60 常量](https://github.com/ray-project/ray/blob/ray-2.60.0/python/ray/serve/_private/constants.py#L462-L469) · [proxy handle](https://github.com/ray-project/ray/blob/ray-2.60.0/python/ray/serve/_private/default_impl.py#L227-L248) · [上游测试](https://github.com/ray-project/ray/blob/ray-2.60.0/python/ray/serve/tests/test_cluster.py#L551-L590)

正式基线与 RIDE 使用相同路由设置。统一 OpenAI ingress 到 LLMServer 还有一次内部路由，只有成功请求 ID 与实际模型副本日志逐条对上才能验收。`access_records.py` 以观测到的 PID 和节点回收原行，`audit.py` 拒绝缺失、重复归属、模型/节点不符、资源缺测和副本成员变化。每个宽度均须出现一个饱和点，超出最高测试档时只得到下限。

## 容量和性能实验

[protocol.json](protocol.json) 冻结 SLO、独立校准阶梯、正式重复、GPU 开销和容量门槛。每个正式测量窗开放到达 120 秒，再预留 45 秒排空；未完成的请求保留终态。客户端保持一个 URL，无并发闸门，业务超时关闭。每次请求从真实生成和 usage 核对 512 输入和 128 输出 token。TTFT 使用首个内容块，TPOT 使用首末内容块跨度除以实际输出 token 减一。设备成本为独占 Ray 集群里实际预留 GPU 的时间积分。

用 `production/deployment/release.py` 创建或切换本轮专属 generation；native profile 由原生 `serve.run(build_openai_app(...))` 直接部署，capacity profile 由 RIDE 部署。部署 receipt 提供 `RUN`、Dashboard 和模型入口。table 内所有相对路径均在同一个私有 campaign 的 `study` 目录；用绝对路径作为 `STUDY`，从发布 state 的 campaign 和 profile 的 shared 目录确定。CLI 在受信任 head 调用内层 Ray Job，凭证保留在该 head。以下 shell helper 从仓库根目录运行，变量 `STATE` 为外层 release state 目录。

```sh
check() {
  operation=$1
  tool=$2
  shift 2
  python3 production/deployment/check.py "$STATE" --expected-run "$RUN" \
    --operation "$operation" --tool "$tool" -- "$@"
}
```

1. 在 native profile、单 Ready 模型上运行以下操作。绑定器从四个实际节点读取 NVIDIA UUID，并对实际模型权重、tokenizer、已锁发布 wheel 与模型配置计算 SHA256。切换 generation 后执行 `binding verify`；绑定差异将阻止正式运行。

   ```sh
   check bind binding create "$STUDY"
   check cal measure calibrate "$STUDY" --deployment 'LLMServer:qwen-0.5b' \
     --model qwen-0.5b --tokenizer /models/Qwen2.5-0.5B-Instruct
   check seal measure freeze "$STUDY"
   check read-seal export frozen.json --limit 0
   ```

2. 正式矩阵可用一条命令执行。它按 324 个冻结 key 切换 profile，逐个核验身份、准备测量、收集归属、清理并做最终审计。断线后复用同一条命令与初始 `RUN`。本地 `$STATE/matrix.json` 保留操作回执，已产生的远端操作以同一 ID 读回，失败返回非零并保留现场。

   ```sh
   python3 production/serving/campaign.py "$STATE" --expected-run "$RUN" --manifest-sha256 "$SEAL"
   ```

3. 手工检查单个窗口时，从 `frozen.json` 获取显式 SHA256，按 `jobs` 顺序运行。每个 key 的 operation ID 唯一，脚本拒绝覆盖既有原始数据。一个 key 示例如下；原生基线在 native profile，另外三组在 capacity profile。每次维护式切换后使用新的 `RUN`，同一 campaign 保留原始文件。

   ```sh
   KEY=r0-n1-m0-ray-default
   check bind-current binding verify "$STUDY"
   check "prepare-$KEY" capacity_arm prepare "$STUDY" --key "$KEY" --manifest-sha256 "$SEAL"
   check "measure-$KEY" measure run "$STUDY" --key "$KEY" --manifest-sha256 "$SEAL" \
     --deployment 'LLMServer:qwen-0.5b' --model qwen-0.5b --tokenizer /models/Qwen2.5-0.5B-Instruct
   check "access-$KEY" access_records "$STUDY/$KEY"
   check "remove-$KEY" capacity_arm remove "$STUDY" --key "$KEY"
   ```

   实际限流层 arm 的 `measure run` 额外传 `--endpoint http://127.0.0.1:18701`。临时的容量 writer 在正式测量前退出；无 Mod arm 要求 Runtime 中没有活动 Mod。No-op arm 启动真实的观察型 KV Job，它周期性读状态而不修改引擎。实际限流层 arm 包含完整 HTTP 转发路径。审核器逐次对照端到端 P95、TTFT、TPOT、期限 goodput、资源成本与实际分流。运行 `check reconcile audit "$STUDY" "$SEAL"`。完整矩阵为 324 个测量窗，仅测量时间至少 14.85 小时，另计模型加载、操作与日志归集。

## 混合负载期间的动作与故障

mixed profile 部署同一个 Serve Application 的两个模型。7B 承担持续 Program 和普通 Chat；0.5B 是使用 guarded LLMServer 的独占缓存维护对象。先按 [mixed-calibration.json](mixed-calibration.json) 用独立种子在相同 7B 服务上校准混合到达速率，再启动测试 Mod。预热、实际 reset 和重新填充的引擎计数器须同属一个 KV 副本；默认服务保持观察模式。独立的授权 Job 使用准确的 Runtime ID、模型 Job、Application epoch、controller owner UID 和实际 Actor ID。不同 Mod 的写凭证分别生成，恢复后的 KV Actor 必须从原 journal 读出同一回执。

```sh
check mix-cal mixed calibrate "$STUDY"
check mix-setup fixture setup --root "$STUDY" --expected-run "$RUN"
check mix-freeze mixed freeze "$STUDY"
check mix-digest export mixed-plan.json --limit 0
check mix-run mixed run "$STUDY" --manifest-sha256 "$MIXED_SEAL" --output "$STUDY/mixed-run"
check mix-audit mixed audit "$STUDY" --manifest-sha256 "$MIXED_SEAL" --output "$STUDY/mixed-run"
check mix-remove fixture remove --root "$STUDY"
```

正式负载到达 3,660 秒，每 300 秒在校准容量 30% 和 80% 之间切换。限流层先持有再放行请求；Instance 扩/缩期间由 Ray Serve 操作副本；KV reset 读取引擎查询/命中；随后杀死具名 KV Actor 并以原配置创建新 Job，再只对属于本次双副本模型的一个 Actor 注入故障。数据端记录每个任务、每轮结果、显式 Program 释放和故障。审计要求每次动作均与真实成功生成的时间区间重叠，60 个一分钟窗口均有到达和成功生成。出现未解释的失败则非零退出。任何一步遇到不支持的接口、缺失的计数器或身份变化都保留失败；已完成的窗口与原始请求不回填。发生注册部分失败时运行相同的定向 remove，未知 Job 先按操作 ID 调和。

`export` 仅提供当前私有 campaign 的 allowlist 文件，`--limit 0` 读取哈希，`--offset` 和 `--limit` 支持分页。每页校验相同的整文件 SHA，解码后从偏移零拼接，最后再计算 SHA。operator manifest、控制器凭证、配置和其它文件均不在导出清单。动态失效/故障运行只允许在专属验收集群内执行。

## 执行状态

历史四卡分流和 MB0 原件已重算。生产单入口 1/2/4 容量、不同 Mod 的开销分解及动态混跑须以本次发布物的 GPU 原件判定。单元测试只覆盖契约、作用域和证据拒绝路径。

```sh
python3 -m unittest discover -v -s production/serving -p test_serving.py
```
