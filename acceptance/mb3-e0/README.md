# Ray Serve LLM 上的 Instance Controller

![Ray Jobs、Instance Actor、Serve 管理端与推理端的数据流](architecture.svg)

RIDE 通过已有的 `ride.controllers` entry point 加载 `instance-serve-scaling`。模型 Job 用 `build_openai_app` 和 `serve.run` 创建应用。Mod Job 连接同一 Ray 集群，以实际 Application 和 Deployment 名称生成唯一 Actor 名称。在 RIDE SDK 中，`ServeCapacity.observe()` 读 Ray Dashboard，`submit()` 校验部署时间、当前目标和冲突配置，提交期望副本数。Actor 在自己的容量预算内串行写入。Serve Controller 分配 GPU、启动 LLMServer、选择缩容副本并排空请求。vLLM 在副本内部加载模型。Job driver 在自动模式轮询需求并运行策略，Actor 负责动作校验和提交。停止 Mod 时，已提交的目标容量继续由 Serve 维持。

## 运行接口

模型配置使用固定初始 ingress 与 LLMServer 容量，`external_scaler_enabled: true`。RIDE 模型端口在本次隔离环境为 18671，管理端口为 18675，SDK 的 `ServeCapacity.discover(dashboard, route_prefix, deployment=...)` 按 route_prefix 从 `GET /api/serve/applications/` 发现带 Job 后缀的 Application，再从其 deployments 取实际模型 Deployment。多模型路由必须提供唯一的实际 Deployment 名称。每条容量动作使用 `POST /api/v1/applications/{app}/deployments/{deployment}/scale`。HTTP 回执只表示接受；Ready、请求归属和释放需分别查询。插件配置示例及其 SHA 冻结见 [wheel_smoke.py](wheel_smoke.py)。该脚本走标准 `RideClient.models` 与 `RideClient.controllers` 接口，启停均携带 Job ID 前置条件。

在可信且隔离的管理域内，同一目标只允许一个具名 RIDE writer，并拒绝启用了原生 autoscaling 的应用。Ray 管理员仍然具备直接写入权限。管理端 POST 没有原子 compare-and-set，Actor 重启也会清空其动作 ID 缓存。[同目标双写探针](actorsmoke05/effects.jsonl)捕获了重复 Job 的 ActorAlreadyExistsError，并核对原 Job 仍持有目标。部署时要限制 Dashboard 写权限。授权请求级排空需要显式开启 `request_level_drain`。当前 Adapter 拒绝未启用此选项的缩容。Serve 内部调度器选择具体副本；公开容量 API 只接受副本数。原生 graceful shutdown 等待在途请求并受 Serve 的关闭期限约束。Program 在两轮间执行工具时可能没有 HTTP 请求，跨轮 KV、恢复位置和 Program 级安全仍需独立协议及证据。

| 机制 | Ray 2.60.0 实测 | 原始记录 |
|---|---|---|
| Deployment Custom Autoscaling Policy | 自定义函数驱动 CPU 探针，2 个不同副本 Ready | [策略读回](e0policy02/effects.jsonl) |
| Application-level Autoscaling Policy | 应用级函数驱动相同探针，2 个不同副本 Ready。安装包的说明仍标注开发中，兼容范围限此版本 | [策略配置与身份](e0policy02/effects.jsonl) |
| External Scaling API | 两张 A6000，真实 Qwen2.5-0.5B-Instruct，目标和 Ready 同步收敛到 1、2、1 | [独立断言](e0scale02/audit.json) · [带时间原始数据](e0scale02/effects.jsonl) |

核验了安装包的 dashboard 路由、配置、schema、autoscaling state、deployment scheduler 和 replica 六个源文件，SHA256 均与上游 tag 一致。该次复用已验收的无限业务等待 ingress 补丁，Ray 扩缩容代码沿用原实现。详见 [源文件与提交作业哈希](source-identity.json)、[wheel 锁](../runs/v01-four-9455/wheel-lock.json)、[兼容环境与平台镜像](../runs/v01-four-9455/ride-v01-images-live.log)。已有 admission/KV 模块仍可按各自已有接口作为 Job 托管，跨 Mod 组合、主动 KV 迁移及整个平台的 Program 级安全没有因此得到验收。

## 版本与模块

| 组件 | 源码与执行身份 |
|---|---|
| RIDE 管理服务、模型 Job 与 SDK | `feat/ray-serve-llm-reference@8373135b4776d0f410c470c4041fa420692031ee`，`src/ride/serve_model.py`、`src/ride/sdk/serve_capacity.py`，wheel `0.3.4+ridev01.5` |
| Instance Controller 插件 | `codex/independent-controller@696f6659683f7e0ad2a5e1a100a7f340aafbb918`，`src/instance_controller/{serve_adapter,serve_actor,serve_demand,policy}.py`，wheel `0.1.7+serve260.2` |
| 已安装的 Ray | `2.60.0`，包内 commit `b7f4259e944bf6959f721b106adc366ddfa0c356`。上游 release tag 指向 `ad7245ffb7d4c289e0d14cb2fd8c02af3c09433d` |
| 引擎与设备 | vLLM `0.30.1rc1.dev535+gd2125ea68`，tm1、tm4 各一张 A6000 用于 E0 和性能；tm2 一张用于独立 wheel 验收 |
| 实验执行身份 | 原始 E0/性能 Job 使用固定 wheel 加随 Job 分发的源码。每个模块的实测提交摘要见 [source-identity.json](source-identity.json)。新增发现接口和显式 Ray executor 绑定另经 wheel 故障隔离试验；冻结性能试验使用最初提交的策略代码。 |

Ray 自身的路径是 `python/ray/dashboard/modules/serve/serve_head.py::scale_deployment`、`python/ray/serve/_private/deployment_scheduler.py::_get_replicas_to_stop`、`python/ray/serve/_private/replica.py::_drain_ongoing_requests`。Serve 会调用部署类的析构方法，它发生在关闭流程中，不提供外部 Controller 选择待停副本或否决缩容的接口。

## 复测

在参考仓库根目录执行。脚本绑定已授权的 9455 工作区 session、节点资源和固定版本。使用新的唯一小写字母数字运行 ID。先安装相邻的 `instance-controller` 源码 checkout，或使用已归档的两个 wheel 运行打包验收。集群资源分别为两张 GPU 或单个 smoke GPU。

```sh
python3 acceptance/mb3-e0/reproduce.py e0scale02 e0scale03
python3 acceptance/mb3-e0/status.py e0scale03
# 等该 Job 结束后，取回逐事件证据，重新计算断言
python3 acceptance/mb3-e0/collect.py e0scale03
python3 acceptance/mb3-e0/verify.py e0scale03

# wheel 验收包含真实模型部署、杀 Actor、重启和按精确 Job ID 卸载
python3 acceptance/mb3-e0/launch_wheel.py actorsmoke06
# 重跑冻结的两波负载，完成后复核
python3 acceptance/mb3-e0/reproduce.py mb3bench01 mb3bench02
python3 acceptance/mb3-e0/status.py mb3bench02
python3 acceptance/mb3-e0/collect.py mb3bench02
python3 acceptance/mb3-e0/audit_bench.py mb3bench02
```

所有验收 Job 均在 finally 删除所拥有的 Serve 应用并退出私有 Ray 进程；真实 RIDE 安全卸载入口为 `management.controllers.stop(id, expected_job_id=job)`、`management.models.stop(id, expected_job_id=job)`。两者分别控制 Mod 与模型。实验没有修改共享 Serve 配置。压测协议、各臂固定资源和 GPU 秒积分口径见 [contract.md](contract.md) 及 [bench-plan.json](bench-plan.json)。
