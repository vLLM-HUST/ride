# 9460 私有 Ray 管理面

该入口将仓库正式 RIDE Runtime 和生产鉴权 HTTP handler 作为 head 上的长期 Ray Job 启动。第三方 runtime-observer 由公开 SDK 注册为第二个 Ray Job，只读 capabilities。它通过 HTTP GET 报告管理面的实际协议、状态和观察时间。它没有申请 NPU、部署模型、提交控制策略或修改伸缩配置的接口。正常模型推理和扩缩容仍由 Ray Serve 所有。

## 部署与检查

操作员从本仓库根目录运行，私有 generation 取自对目标工作区验证过的 active.json。每条命令都拒绝错误 generation。必须使用目标 head 的授权网关。脚本把冻结代码及观察插件 wheel 安装到自己的不可变 capsule 目录，管理进程导入原隔离 venv 中已锁定的 Core 和官方插件。启动前逐个验证 wheel SHA、包版本及所安装的 Python 与 entry point 文件。端口 18676 和 18677 位于 head 回环地址。

```sh
ctl=production/alternatives/9460/control/operate.py
python3 "$ctl" start --expected-run "$PRIVATE_GENERATION"
python3 "$ctl" status --expected-run "$PRIVATE_GENERATION"
python3 "$ctl" stop --expected-run "$PRIVATE_GENERATION"
```

start 对同一活动 generation 幂等。stop 核对 owner 记录、管理 Job 命令、Runtime 身份以及观察器 Job ID，先停止观察器，再停止管理 Job。若 Runtime 还有其他登记的资源，则要求其所有者先处理。退休的 generation 保留所有记录，不会通过同一不可变 Job ID 重用旧状态。新的 private generation 使用新的身份、状态和管理凭据。

管理面 URL 为 head 内 http://127.0.0.1:18676。管理密钥位于 `/workspace/home/ride-production-260/control-state/<private-generation>/<management-job>/management.token`，仅由同一工作区被授权的操作员使用。SDK 读取可通过 RideClient.status()；写操作由生产鉴权保护。观察器没有这份凭据。Runtime 仅列出自己登记的模型；Dashboard 上独立部署的 Serve Application 单独列出。写入操作或采用外部模型需要显式管理流程。

## 已观察到的结果

第一次在父平台注入 RAY_ADDRESS 的环境中启动时，SDK 的实际目标偏向外层 2.48.0，管理和观察器两个 Job 都进入了错误 Dashboard。两个 Job 均已由本次操作定向停止。随后清除 SDK 地址覆盖，验证 JobSubmissionClient.get_address()、实际 GCS 和直接 HTTP /api/version，再在 /api/jobs/<id> 对两套 Dashboard 分别读回结果。[首次直接读回](evidence/placement-first.json) · [外层两个 Job 的退役回执](evidence/misplaced-stop.json)

在私有 generation ride-9460-private-f8d1164420b0 中，独立 HTTP 观察者读到两个目标 Job 在 2.60.0 均为 RUNNING，2.48.0 均返回 404。重复启动复用同一 Runtime 和两个 Job，匿名管理写得到 403。Runtime 自有模型列表为空；这组数据只验收管理面和只读观察器运行路径。之后为专属集群维护定向停止两个私有 Job，均返回 STOPPED。[正式启动](evidence/private-start.json) · [双 Dashboard 原始记录](evidence/placement-private.json) · [独立核查](evidence/audited-private.json) · [维护停止](evidence/private-maintenance-stop.json)

在仓库根目录独立重算当前已归档记录。

```sh
python3 production/alternatives/9460/control/audit_readbacks.py production/alternatives/9460/control/evidence
```

## 正式双模型交接入口

`operate_dual.py` 使用公开 RideClient.models.start 注册 `ray-serve-llm`。既有 Core Adapter 校验 SHA 后提交 `python3 -m ride.serve_model`，由该 Job 构建并持有 Serve Application。它不接管单模型冒烟 Job。正式应用的逻辑资源名为 ride-v01-9460-dual，真实应用名附加 Job 的 Ray ID。两种模型经同一 HTTP 路由服务。每个模型初始一个副本、每个副本申请一整块 NPU。原生自动伸缩和外部扩缩均不启用。生成和等待模型没有业务超时。配置和权重尚待在新的双物理主机代际跑正式验收。

本地已通过锁定 Core wheel 的真实 Adapter.load，核对配置结构、文件哈希失败处理和其他活动服务的拒绝路径。7B 冻结清单使用历史已验证配置、tokenizer、index 的哈希及四份上游 LFS 权重哈希；0.5B 使用单模型存档的锁。此清单本身不证明 7B 已在实际节点上生成。[双模型权重和元数据哈希](dual-artifacts.json) · [软件用例](evidence/dual-cli-test.log)

单模型所有者完成验证并移除其原应用后，按实际 generation、Runtime 和观察器 Job ID 操作。retire-observer 只接受当前只读插件的完整 Job ID。preflight 检查四节点所有模型文件、index 和分片，拒绝已有 Serve 应用和剩余其他 Mod。这会从共享存储多次顺序读取大模型，须在专属交接窗口进行。若 7B 的实际目录不同，显式传入 `--model-7b`，锁定字节仍需完全相等。

```sh
tool=production/alternatives/9460/control/operate_dual.py
python3 "$tool" retire-observer --expected-generation "$GEN" --expected-runtime "$RUNTIME" --expected-observer "$OBSERVER_JOB"
python3 "$tool" preflight --expected-generation "$GEN" --expected-runtime "$RUNTIME"
python3 "$tool" start --expected-generation "$GEN" --expected-runtime "$RUNTIME"
python3 "$tool" status --expected-generation "$GEN" --expected-runtime "$RUNTIME"
python3 "$tool" stop --expected-generation "$GEN" --expected-runtime "$RUNTIME"
```

status 需要两种模型实际 Ready，各有一个 NPU 模型副本且位于不同 Ray 节点，私有 Dashboard 有该模型 Job、外层查询为 404。核对实际模型目录，并让每个模型完成一条流式和一条非流式请求，输出实际内容、token 用量与副本信息。stop 仅向已记录的模型 Job 发送带 expected_job_id 的停止请求，并等待应用消失且四个 NPU 预留资源重新可见。当前文档中的这些命令仅构成正式资格路径；必须保留它们在实际目标上的回执才能作出双模型判定。

在后续双物理主机代际 `ride-9460-private-b41fab4d4cc1` 上，按新拓扑重新部署并重试，独立核对的 Runtime 为 `e4664888790141459fd12126b13c8a55`。2.60.0 与外层 2.48.0 的直接 HTTP 读回符合预期。此回执仍只对应管理面和只读 Mod；两个模型各自的推理结果必须来自正式模型路径。[跨主机代际启动](evidence/cross-node-start.json) · [独立双 Dashboard](evidence/placement-cross-node.json) · [实际重算结果](evidence/audited-cross-node.json)

### 保留 0.5B 在线服务的资格部署

`--preserve-smoke` 会按 Job、应用启动时间、actor、副本和实际生成回执识别现有单模型。新应用另占两块 NPU，复用原 Serve proxy；三个空闲 NPU 应剩一个。跨代际执行需重新绑定身份。已在当前代际实测温切换前置条件。[实际单模型回复和资源快照](evidence/warm-check.json)

三 Mod 资格配置使用独立路由 `/ride-v01-9460-dual-qualification`。该应用允许 External Scaling，关闭所有原生自动伸缩策略。仅 0.5B 使用受保护的 KV 后端。配置文件记录凭据文件路径，凭据仅存在专属工作区。7B 用于正常流量。启动模型时所有策略均关闭。[实际锁定安装包的 LLMConfig 读回](evidence/three-mod-schema.json)

```sh
tool=production/alternatives/9460/control/operate_dual.py
args=(--profile three-mod --preserve-smoke --expected-generation "$GEN" --expected-runtime "$RUNTIME")
python3 "$tool" handoff-check "${args[@]}"
python3 "$tool" retire-observer "${args[@]}" --expected-observer "$OBSERVER_JOB"
python3 "$tool" preflight "${args[@]}"
python3 "$tool" start "${args[@]}"
python3 "$tool" status "${args[@]}"
for role in request kv instance; do
  python3 "$tool" mod-lifecycle "${args[@]}" --role "$role" || exit 1
done
```

每次 Mod 生命周期检查读取真实 Job、Actor 或限流层身份，并在定向停止前后调用 7B。动作结果和性能收益须另行验收。若引擎明确不提供本地缓存计数器，状态读回报告 UNSUPPORTED。若调用发生其他异常，报告 READBACK_FAILED。停止资格应用时使用同一组身份参数调用 `stop`，预期释放两块 NPU，保留单模型，随后再做一次真实生成。

### 在同一 Ray 代际重新部署

双模型重复提交同一 `--release` 返回同一 Job。需要重新部署时，先定向停止原模型并核销资源，再以新的 `--release second --previous-job "$OLD_MODEL_JOB"` 执行 preflight、start、status。旧 Job 须属于同一 Runtime 且处于终态，原 route 须已删除，原 owner 收据保留。清理整套管理服务时使用 `operate.py stop --expected-run "$GEN" --expected-management-job "$MANAGEMENT_JOB"`。该入口直接核对既有管理 Job 的部署源、实际 Dashboard、Runtime、模型和 Mod 终态，保留同一 Serve Proxy 中其他人的应用。管理面再次安装使用 `operate.py start --expected-run "$GEN" --release second`。查询既有管理服务可用 `operate.py status --expected-run "$GEN" --expected-management-job "$MANAGEMENT_JOB"`，包括观察器已按预期停止的情形。

9460 第一次启动双模型时两个引擎导入 acl 失败。单模型在镜像 PYTHONPATH 后保留 CANN，首次双模型配置覆盖了该路径。同一环境的 Python import A/B 记录了实际动态库位置。定向卸载仅清理首次失败的模型 Job，确认回收两份 NPU 容量后，原 0.5B 又生成了 8 token。修订后的实机命令须在以上 args 数组中加入 `--binding-revision acl1`。不可变 RIDE 资源及其路由将附加 `-acl1`。[首次错误](evidence/qualification-model-errors.json) · [Python 导入 A/B](evidence/acl-path-ab.json) · [释放与原服务生成](evidence/qualification-acl-failed-release.json)

修订 acl1 的实际 App 为 `ride-v01-9460-dual-qualification-acl1-22000000`。两个模型各占一块 NPU，使用同一路由完成流式和非流式。0.5B 两次用量均为 33 输入、16 输出，7B 均为 33 输入、6 输出。另一个独立冒烟应用随后生成 8 token。三类官方 Mod 先后启动、返回真实身份并停止。每次停止前后均由同一 7B 模型生成。私有 Dashboard 读取到三个 STOPPED Job，外层 Dashboard 均返回 404。本轮未提交引擎写动作；实际 guarded 0.5B 缺少副本本地缓存命中和查询计数器，返回 UNSUPPORTED。[双模型生成原件](evidence/qualification-acl1-readback.json) · [双 Dashboard、Actor 或 HTTP 身份、6 次请求](evidence/qualification-acl1-independent.json) · [独立核验程序](audit_live_dual.py)

从正式发布审查的 wheel 安装第三方 readiness-history 到管理 Job 的专属插件路径。安装和字节核验不依赖运行中的内层 Ray。
```sh
python3 production/alternatives/9460/control/operate.py stage --expected-run "$GEN"
```
stage 已在工作区真实返回第三方入口及三个官方 Mod 的入口。[实际分发读回](evidence/p8-capsule-stage.json)

2026-12-04 21:49 CST，首次准备联合维护时，目标 head 的外层 Ray 和 Dashboard 可连接，内层 GCS、Serve、私有 Dashboard 和 RIDE 全部拒绝连接；冒烟删除工具在第一步 Dashboard 查询即失败。两个目标 peer Pod 均 Pending，调度事件指向目标主机 disk-pressure。该次命令没有执行删除。旧成功部署证据保留，服务恢复后须在新 generation 重新验收。[端口读回](evidence/pressure-sockets.json) · [Pod](evidence/pressure-pods.txt) · [调度事件](evidence/pressure-event.txt)

### 官方限流层通过 Ray 读取引擎指标

原始资格部署通过原生 OpenAI ingress 转发生成。旧限流层在同一 URL 获取引擎指标时得到 HTTP 404，在正式混跑中将已激活模型判为不健康。该轮次保留了校准、失败请求、等待中的 Program 和其余 Controller 动作。

修订资格部署开启 7B 的 `log_engine_metrics`，并保留 0.5B 的进程内前缀缓存计数器。限流层单独使用带哈希的 `0.1.5+ridev01.2` 安装目录，从当前 Ready Replica 对应的 Ray 节点抓取 `ray_vllm_*` 指标。每个样本匹配 Replica ID 与 Worker ID，同时检查 Application、Deployment、节点及前后两次成员集合。读不到队列、KV 缓存容量或使用率时健康状态保持 false。CPU 单测和包安装均不代替这四项指标的实机验收。

在上一个带有独立所有权的模型与 Controller 已定向卸载后，操作员可运行以下命令。它需要现有私有控制面、四张空闲 NPU、两模型权重和明确的实机窗口。

```sh
python production/alternatives/9460/control/stage_request_metrics.py
python production/alternatives/9460/control/run_metrics_qualification.py \
  --generation "$RIDE_PRIVATE_GENERATION" --runtime "$RIDE_RUNTIME_ID" \
  --revision metrics2 --model-7b /workspace/home/ride-production-260/models/Qwen2.5-7B-Instruct \
  --out "$NEW_EVIDENCE_DIRECTORY"
```

上述入口从新应用开始，重新校准并冻结 trace，然后提交 3,660 秒正式混跑与独立审计。每次正式运行与审计均保留退出码。结果目录须为新路径。所有权标识随首次调用写入，可用于部分失败后的精准恢复或卸载。

### 区分模型服务和限流层健康状态

`read_request_metrics.py` 在私有 head 上检查同一 Application 的实际模型 Job、OpenAI 模型列表、7B Deployment 和当前 Replica 的引擎指标。结果中的 `native_model_catalog_ready`、`request_telemetry_ready` 可以分别为 true 和 false。完整模型就绪证据另见该次 `operate_dual-status.json` 中四次带真实 token 的流式和非流式生成。团队服务默认不启用这些实验策略。

已授权用户在限流层遥测故障时，可从当前 RIDE 模型登记读出 `endpoint`，直接访问 `<endpoint>/v1/chat/completions`。这条路径属于 Ray Serve LLM 的原生模型服务。正式 Controller 实验仍按冻结 trace 向本次限流层发送请求，在结果中保留排队、失败和窗口结束记录。

`0.1.5+ridev01.2` 的真实反例见 `evidence/recovered-9460/metrics2`。同一 7B 副本启动时从 Ray exporter 成功读出 127,104 token 的 KV 容量；在空闲期，原生 exporter 会先淘汰一次性的容量时序，随后淘汰队列和使用率时序。在这一状态下两种模型仍能真实生成，限流层的健康检查拒绝放行。版本 `.4` 从同一 vLLM 进程的 Prometheus registry 实际读取三个动态值，定期向 Ray exporter 发布，并校验样本时间及引擎初始化时按 Actor 和 Worker 保存的块大小与数量。启动资格命令增加 `--engine-geometry --engine-sampler`，使用独立版本标识和输出目录。性能结论取自正式实验数据。
