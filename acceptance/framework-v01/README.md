# RIDE v0.1 Programmable Control Plane

![控制面与请求流](architecture.svg)

## 安装和运行

本版本复用 9455 的现有 Coder 工作区、模型目录及固定 Ray 2.60.0 软件包。完整的依赖、wheel、硬件和资源清单见 [release.json](release.json)，原始软件包清单在 [wheel-lock.json](../runs/v01-four-9455/wheel-lock.json)。运行环境还使用上次验收的无限业务等待 ingress 补丁。四个真实 GPU 节点分别预留 4 CPU 和 1 GPU；head 的 HTTP 服务仅在工作区内部监听。网络从操作者 Mac 的 en0 经校园网 SSH 进入已授权工作区，使用本机已有的 `campus-50032` 可信主机密钥；无须把凭证放入发布包。

持续服务入口使用同一个模型和三个官方 Mod，启用确定性的请求放行，保持运行直到收到该应用的卸载信号。

```sh
python3 acceptance/framework-v01/deploy.py frameworkservice01 --service
python3 acceptance/framework-v01/progress.py frameworkservice01
python3 acceptance/framework-v01/remove.py frameworkservice01
```

从 RIDE 仓库根目录运行综合验收，使用独立的 `framework` 开头运行名。运行 ID 固定配置与程序摘要，回收命令还会比对实际 Ray 提交内容。端到端验收模式最后自动删除自己的应用并释放设备。

```sh
python3 acceptance/framework-v01/deploy.py frameworkdemo01
python3 acceptance/framework-v01/progress.py frameworkdemo01
python3 acceptance/framework-v01/status.py frameworkdemo01
python3 acceptance/framework-v01/collect.py frameworkdemo01 events.jsonl
python3 acceptance/framework-v01/verify.py frameworkdemo01
```

提前回收仅作用于精确绑定的运行，在受控检查点按相反顺序停止各自 Job；提前回收的运行不能作为 60 分钟通过证据。

```sh
python3 acceptance/framework-v01/remove.py frameworkdemo01
```

## 三个官方 Mod

| Mod / Python entry point | 生命周期 | 对象与动作 | 独立读回 |
|---|---|---|---|
| `request-throttling-managed` | RIDE Runtime 提交 Ray Job，Job 运行限流层 HTTP 服务 | `Instance.activate`，请求按 Program 排队和放行 | 队列、状态版本、生成及显式 release |
| `serve-kv` | Ray Job 拥有具名 Actor，命名空间 `ride-kv-mods` | `KVState.reset_prefix_cache`，调用已安装的 `LLMServer.reset_prefix_cache` | 同一前缀的 vLLM 查询/命中计数，重置前、重置后和重新填充后分别采样 |
| `instance-serve-scaling` | Ray Job 拥有具名 Actor，命名空间 `ride-instance-mods` | `InstancePool.set_capacity`，通过 Dashboard 提交目标副本数 | Dashboard 返回的 target、RUNNING 身份和节点，及独立访问日志 |

KV 动作限实验独占且无在途业务的单副本部署。调用方负责静止业务，Mod 检查实际副本数和部署 epoch；此版本不提供跨调用方的静止锁。外部执行器使用已有 Ray LLMServer 和 vLLM 引擎的前缀缓存重置能力。LMCache 的跨实例 copy、TokenCake 的工具窗口调度、Program 恢复和 KV 迁移不属于这项动作。源码见 [KV Mod](../../mods/serve-kv/ride_serve_kv/__init__.py)、[SDK 动作执行](../../src/ride/sdk/external_actions.py)、[Serve 容量适配器](../../src/ride/sdk/serve_capacity.py)、[统一工作负载](exercise.py)。

## SDK 与扩展

包在 `pyproject.toml` 的 `ride.controllers` entry point 声明类型。Adapter 的 `command(spec)` 校验冻结配置并给出 Ray Job 入口，`probe(spec)` 返回实际对象身份和 `controller_ready`。三个 Mod 通过同一 `RideClient.controllers.start/describe/stop` 管理。Job 负责进程生命周期；Actor 提供命名、串行的执行入口。模型是单独的 Job，Serve 拥有副本并选择具体的排空对象。

动作使用 `make_action(snapshot, action, parameters, operation_id=..., actor_id=...)`。执行方核对目标 kind、name、UID、owner、resource_version 和授权身份。请求状态动作在本地 journal 事务中完成。外部 KV / 容量动作由 `ExternalActionOwner` 先持久化操作意图，再调用引擎或 Dashboard，返回 `ride.action-result/v1`。相同操作与参数重放原回执；中断造成 UNKNOWN 时保留不确定性。容量回执为 ACCEPTED，KV 回执为 ENGINE_RETURNED，各自需要实际运行状态或缓存行为确认。受信 Ray 集群管理员仍可直接访问引擎；这个权限边界限定在工作区内部。

普通 Chat 的 Ready 判定同时要求实际 Application RUNNING、所有部署 HEALTHY 且有 RUNNING 副本，以及模型 catalog 正确。MB0 保留原先的到达时间、期限和 goodput 分母；历史请求长尾与修复后重复分别列示。形式化门槛见[冻结协议](contract.json)，此前两波扩容策略的负例保留在 [MB3 报告](../mb3-e0/report.html)。

## 工作区内的服务验证

在 head 的工作区网络内，模型 HTTP 入口为 `127.0.0.1:18671/<route_prefix>`，限流层监听 `127.0.0.1:18701`，RIDE Runtime 监听 `127.0.0.1:18676`，Serve 管理端为 `127.0.0.1:18675`。在看到 `serving` 后可经同一工作区的正常客户端发出请求、验证实际 token 数，并释放 Program。回收时从模型及三个 Mod 的当前 Job ID 逐项确认终态。

```sh
python3 acceptance/framework-v01/service_check.py frameworkservice01
```

启动服务与验收模式均需独占该工作区的四个 GPU 槽位及上述节点端口。首次部署应使用新的运行名。服务的依赖镜像、Ray wheel 缓存和模型位置在发布清单中固定；这个复部署入口针对已验收的 9455 工作区。

## 独立取证

打开[工程验收 HTML](report.html)和[机器可读判定](summary.json)。可用 `gzip -dc framework05/executed.py.gz | shasum -a 256` 在本目录重算实际提交到 Ray 的代码摘要。限流层、KV 和 Instance 动作共享状态对象与回执格式，控制决策存储在各 Mod 内。同一作业时间线覆盖排队、放行、主动失效、扩缩容和故障。缓存失效探针使用已静止的单副本，持续运行阶段使用一个 Ready 副本。普通 Chat 框架开销独立在三台 A6000 上按固定顺序交错重测。

在验收作业仍在运行时即可从四台机器逐个核对副本日志。下面第三条命令在结束后执行，补齐所有长稳期间的记录。

```sh
python3 acceptance/framework-v01/collect.py frameworkdemo01 events.jsonl
python3 acceptance/framework-v01/access_logs.py frameworkdemo01
python3 acceptance/framework-v01/collect.py frameworkdemo01 events.jsonl
```
