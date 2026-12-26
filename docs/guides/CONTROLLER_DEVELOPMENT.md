> 当前部署边界：[复用已有 RayCluster](../reference/DEPLOYMENT_POLICY.md)。RIDE 只管理自己的 Jobs；不得按验收新建 Coder 模板／工作区。CPU 测试不替代真实 NPU 端到端验收。

# Controller 开发与 RIDE 接入指南

目标是让开发者实现自己的 Controller，然后用统一命令将独立进程部署到已有 Ray。
RIDE 是控制平面；Controller 是策略与服务实现；Ray 是进程执行底座。
[首次上手](FIRST_CONTROLLER.md) · 本指南对应 SDK 0.3.4、协议版本1。接口说明见[公共SDK](SDK.md)，当前实机及未验收范围见[跨仓库路线图](../architecture/CONTROLLER_ROADMAP.md)。不把协议版本、插件发现或健康检查当作策略正确性证明。

## 1. 系统责任与运行路径

```mermaid
flowchart TB
    User[开发者：ride start / get / logs / stop] --> RIDE[RIDE 控制平面\n实例配置、Job ID、状态、日志与生命周期]
    RIDE -->|提交独立进程 / 查询 / 停止| Ray[已有 Ray 集群：Ray Jobs]
    Ray --> Controller[Controller 进程\n策略、状态与请求处理]
    Client[模型客户端] --> Controller
    Controller --> Backend[vLLM 等模型后端]
    Controller -.健康与实际身份.-> RIDE
```

RIDE 负责配置校验、Ray Job 提交、资源与运行环境传递、实例持久化、重复启动保护、
仅停止自己记录的 Job、状态与日志查询。它不实现 Controller 的调度策略。
Controller 负责业务策略、业务状态、后端通信及自己的 HTTP 服务；不应自行创建或停止 Ray 集群。
图中的请求转发适用于 Request Throttling；其他 Controller 可以不在请求路径上，接入时需另定义其可观测接口。
Ray 已存在，由部署环境提供。Coder 管理工作区及访问入口，不承担 Controller 策略。

## 2. 开发一个独立 Controller 进程

Controller 使用独立 Python 包，提供可重复启动的进程入口，例如：

```sh
python -m your_controller --backend http://model-host:8000 --listen 0.0.0.0:9011
```

配置必须显式传入。不要在包导入时启动服务，也不要依赖 RIDE 工作目录中的隐藏状态。
将依赖版本、来源与兼容范围写入 Controller 自己的包配置和文档。
进程日志写到标准输出与标准错误，才能通过 `ride logs` 获取。
后台线程和连接应随进程退出释放；当前 `ride stop` 是 Ray Job 停止，不承诺 graceful drain。

新的独立Controller优先使用公共`ride.sdk.PythonControllerAdapter`，提供下列进程接口：

| 接口 | 当前读取方式与用途 |
|---|---|
| `GET /health` | HTTP 200且JSON `status=ok`；Controller自己定义是否已具备服务条件 |
| `GET /identity` | JSON包含`id`、`role`、`configuration_sha256`、`protocol_version`；公共适配器按冻结配置逐项核验 |
| `GET /status` | JSON，返回本Controller可观察的状态；字段由公开API约定，不伪造其他策略的状态 |
| 标准输出 / 标准错误 | Ray Job 日志 |

配置采用`ride.controller/v1`，使用绝对配置路径、配置SHA和独立状态文件。适配器构造命令前检查配置与实例id/endpoint一致；运行进程再次核配置SHA。公共适配器的探测有独立2秒运维期限，不把它用于业务请求。它不校验算法效果，也不自动保证源码版本；来源文件、实际加载实现及SHA仍需验收。

内置旧`request-throttling`类型保留`/migration-identity`、`/programs`专用探测，属于兼容入口。新`request-throttling-managed`、`kv-control`、`instance-scaling`使用公共适配器，独立安装、独立发布；其他Controller无需伪造`programs`或`scheduling_enabled`。
健康、进程运行与策略有效是三个不同结论：健康检查不能证明策略正确或性能收益。

## 3. 接入 RIDE：独立包注册适配器

现在支持 Python entry point `ride.controllers`。独立包注册一个适配器，RIDE 自动发现。
新建插件可用 [Template](https://github.com/vLLM-HUST/ride-controller-template)。并发限制实例见 [ride-controller-demo](https://github.com/vLLM-HUST/ride-controller-demo)。
包含模型服务插件与真机集成验证记录的第三方实现示例见 [MORI KV Controller](https://github.com/Anjiangy/mori-kv)（提供 `mori-kv`、`mori-kv-request`、`mori-vllm` 入口；独立仓库，验收边界见该仓 `docs/ACCEPTANCE.md` 与 `acceptance/RESULTS-REVIEW-20261221.md`）。

```toml
[project.entry-points."ride.controllers"]
demo = "ride_controller_demo.adapter:Adapter"
```

适配器提供两个静态方法：`command(spec) -> str` 校验配置并构造进程命令，
`probe(spec) -> dict` 返回 `controller_ready` 布尔值及可选 health/identity/status。
遵循上述公共协议时，可直接继承共享适配器；策略及进程实现仍在自己的包中：

```python
from ride.sdk import PythonControllerAdapter

class Adapter(PythonControllerAdapter):
    module = "your_controller"  # 本包的 python -m 入口
    role = "your-role"          # 与本包冻结配置的role一致
```

进程入口接受`--configuration`和`--configuration-sha256`，通过`load_configuration`读取；该函数只验证配置，不启动服务。`RideClient`用于模型管理，`PeerClient`用于其他Controller公开API；禁止import其他策略包的内部实现。实际独立包示例：`instance_controller.adapter`、`kv_controller.adapter`。
Ray 生命周期、Job ID、日志和持久化由 RIDE 统一管理；新类型不修改这些核心代码。
管理环境和执行节点均需安装包；安装后重启管理进程以使用更新版本。
重复注册同名类型会拒绝；内置 request-throttling 类型保留现有兼容路径，不允许覆盖。
当前通用 CLI 提供 endpoint/port/runtime-env/resources 等配置；新增专用参数可通过
JSON `--config` 传递。公共SDK已提供配置、适配器、客户端和独立SQLite Journal；客户端核协议和服务端能力，不静默降级。它不提供通用策略算法、跨管理副本一致性或插件进程的安全隔离；第三方插件须按部署环境的信任边界安装。

接入完成后的统一命令形式：

```sh
ride start --ray-address http://ray-head:8265
ride start controller <已注册类型> --name <实例名称> <该类型配置参数>
ride get controller
ride describe controller <实例名称>
ride logs controller <实例名称>
ride stop controller <实例名称>
ride start controller <实例名称>
```

类型描述实现，名称描述运行实例。同名配置冲突会拒绝，修改配置需使用新实例名。
Controller 包必须可从 Ray 执行环境导入；可预装到执行节点，或提供 `--runtime-env`。
管理环境与执行环境使用同一冻结版本；配置文件在两端路径和SHA必须一致。若使用部署payload，沿[标准安装部署入口](INSTALL_AND_DEPLOY.md)传送和读回，不以本机import通过代替实际镜像检查。
用 `--num-cpus`、`--num-gpus`、`--resources` 明确声明资源。
服务 endpoint 必须对应实际执行节点和监听端口；当前 RIDE 不自动分配端口或提供负载均衡。
不同节点之间不能用 localhost 作为彼此的服务地址。

## 4. 每个 Controller 的接入验收

先在 CPU 云端使用 Mock 后端验证平台流程，再按需要验证真实模型与硬件。
Mock 只替代模型组件，RIDE、Ray 和 Controller 应真实运行。

| 验收层 | 必须给出的证据 |
|---|---|
| 打包与配置 | 独立安装、入口启动、缺失或错误参数被拒绝 |
| 平台生命周期 | Ray Job ID、RUNNING 与 Ready、日志、重复启动不重复提交、停止隔离、恢复 |
| 实际运行身份 | 版本、配置、加载实现与来源；迁移代码增加来源哈希核对 |
| Controller 语义 | 本类型策略的成功、失败、开关与普通请求隔离用例 |
| 硬件与性能 | 同输入同配置的基线与 Controller 对照，原始日志、错误数及结果口径 |

现有 `ride verify` 提供 Request Throttling 的平台验收起点：

```sh
ride verify --controller throttle-main --model-service model-main \
  --model <served-model-name> --lifecycle --output acceptance.json
```

它不是适用于所有 Controller 的完整验收器。新类型需实现自己的验收判据并接入自动测试。
未执行项保留 `NOT_RUN`；不得把平台 PASS 写成语义或性能 PASS。
验收应在隔离、临时、自己拥有的云端环境运行；先保存原始证据，再清理。

源码入口：[命令](../../src/ride/__main__.py)、[类型映射](../../src/ride/registry.py)、
[Ray 生命周期与探测](../../src/ride/runtime.py)、[验收契约](../reference/ACCEPTANCE_CONTRACT.md)。
已有类型的操作步骤见 [CLI quickstart](CLI_QUICKSTART.md)。

## Native model services

`ride.model_services` entry points expose the same small `command(spec)` and
`probe(spec)` contract for external native model packages. A model probe returns
`model_ready`, with optional health/identity/status observations. RIDE retains
Job ownership, state, resources, logs and lifecycle. Built-in vllm/mock-vllm
behavior is unchanged; model packages own their configuration and public CLI.


### Public SDK and external model plugins

The `model_service_plugins` capability explicitly advertises support for `ride.model_services` entry points. A model consumer may require this capability before submitting an engine-specific type. The adapter provides `command(spec)` and `probe(spec)` returning `model_ready`; a running Job alone does not establish model readiness. Built-in vllm/mock-vllm remain compatible.

Public SDK conditional start/stop applies to plugin models as well: use an operation ID and expected prior Job on start, and the exact owned Job on stop. An unknown submission outcome is not retried. No engine SDK is imported by `ride.sdk`.
