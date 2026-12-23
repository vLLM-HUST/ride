# RIDE · 分布式推理控制面

RIDE 负责发现、启动和观测独立的控制器，跟踪自己提交的模型和控制器作业。开发者在插件中实现请求管理、KV 管理或副本管理策略。推理请求直接进入提供业务接口的控制器，管理 API 负责配置和生命周期。

在专用机器上部署真实模型，见[一键启动 Ray、Serve 和 vLLM-HUST](docs/guides/MACHINE_DEPLOYMENT.md#裸机一键启动-rayserve-和-vllm-hust)。[InternLumina-U2 实验](docs/guides/MACHINE_DEPLOYMENT.md#internlumina-u2-文本和文生图)通过同一入口提供文本和文生图任务。此能力使用可选的 `serve` 依赖，实机验收待完成。

## 跑通第一条请求

在 Linux 或 WSL 上准备 Git 和带 venv 的 Python 3.10+。首次安装需要访问 GitHub 和 Python 包索引，运行示例只使用本机 CPU。已经克隆仓库的读者从第三行开始。

如果创建虚拟环境时报 `ensurepip is not available`，请使用带 venv 的解释器。Debian 或 Ubuntu 的系统 Python 可安装对应版本的 venv 包，例如 Python 3.12 使用 `python3.12-venv`。

```bash
git clone https://github.com/vLLM-HUST/ride.git
cd ride
python3 -m venv .venv
source .venv/bin/activate
export NO_PROXY="127.0.0.1,localhost,${no_proxy:-${NO_PROXY:-}}"
export no_proxy="$NO_PROXY"
python -m pip install . -r examples/controller-requirements.txt
python examples/controller_walkthrough.py
```

[示例](examples/controller_walkthrough.py) 启动一个 RIDE 管理进程、两个独立插件和两个模拟模型服务。请求依次经过 **并发控制 → 路由 → 后端 A 或 B**。前四次请求应交替到达 A、B、A、B。脚本随后只重启并发控制器，第五次请求回到 A，收到该后端的第三条回执 `mock-3`。看到 `PASS` 时临时进程已清理。

## 接下来改哪里

| 想做什么 | 入口 | 先看什么 |
|---|---|---|
| 找到 SDK | [公共接口](src/ride/sdk/) · [使用说明](docs/guides/SDK.md) | 安装包 `ride-control-plane`，导入名 `ride.sdk` |
| 写一个路由策略 | [Template 的 policy.py](https://github.com/vLLM-HUST/ride-controller-template/blob/431d1acc16c1b59a581d87269305990e1eb32441/src/course_ride_controller/policy.py) | 改 `decide`，观察请求落点与失败行为 |
| 看策略如何生效 | [Demo 的并发测试](https://github.com/vLLM-HUST/ride-controller-demo/blob/f4656914af5221f567b6cde0ffd3a5c915066ec1/tests/test_demo.py) | 让第一个请求等待，检查第二个请求是否排队 |
| 开发独立插件 | [从安装到双插件联调](docs/guides/FIRST_CONTROLLER.md) · [接入契约](docs/guides/CONTROLLER_DEVELOPMENT.md) | 注册插件，校验身份与配置，读取运行状态 |
| 使用已有 Ray 集群 | [部署示例](docs/guides/FIRST_CONTROLLER.md#ray) · [CLI](docs/guides/CLI_QUICKSTART.md) | 确认节点、配置和服务地址，按 Job ID 查日志 |

上面的软件示例验证请求和生命周期。实际 Ray 部署、真模型推理和性能证据分别见[路线图](docs/architecture/CONTROLLER_ROADMAP.md)。

## 独立 Controller 与公共 SDK（0.3.4 · 协议 1）

RIDE 提供两部分：供各个 Controller 导入的轻量 `ride.sdk` 库，以及负责进程和模型生命周期的管理服务。每个 Controller 在自己的仓库实现策略、独立安装和发布；通过公开 API 协作。Ray 运行这些独立进程和模型，平台提供已有集群。新增策略不需要复制 RIDE，也不需要把策略写进 RIDE 核心。

下表列出三个研究方向。首次运行只依赖公开的 [Template](https://github.com/vLLM-HUST/ride-controller-template) 和 [Demo](https://github.com/vLLM-HUST/ride-controller-demo)，安装命令已经包含二者。各方向的独立研究仓库需要额外权限。可直接阅读本仓的[控制职责与状态归属](docs/architecture/INDEPENDENT_CONTROLLERS.md#5-状态与动作的唯一管理者)和[阶段进展](docs/architecture/CONTROLLER_ROADMAP.md)。

| 项目 | 自己负责什么 | 交给 RIDE 什么 |
|---|---|---|
| Request Throttling | 请求限流、多轮任务归属、请求排空 | 独立进程托管、状态与日志 |
| Instance Controller | 何时扩缩容、Ready 后激活、请求和 KV 双排空 | 通过 SDK 启停准确的模型 Job |
| KV Controller | KV 能力查询、动作验证和排空保护 | 进程托管、配置身份与日志 |

Controller 只导入公共 `ride.sdk`，不导入彼此的策略实现。导入 SDK 不加载 Ray、Torch 或 vLLM，不启动服务。插件通过 `ride.controllers` 注册，遵守统一配置、身份与健康接口；策略循环由独立包运行。

当前已完成独立包的软件检查，以及真实模型的多轮请求、扩缩容、排空和有界恢复验证；完整收益验收仍在进行。当前 KV 后端只读，实际复制不支持；限流层仅支持空状态重启，不承诺非空状态恢复或高可用。详细边界、实际证据和下一项以[统一路线图](docs/architecture/CONTROLLER_ROADMAP.md)为准。

[公共 SDK](docs/guides/SDK.md) · [开发契约与接入方式](docs/guides/CONTROLLER_DEVELOPMENT.md) · [系统设计与可编辑架构图](docs/architecture/INDEPENDENT_CONTROLLERS.md) · [中长期规划](docs/PROJECT_PLAN.md) · [效果验证契约](docs/architecture/CONTROLLER_EVALUATION.md)

## 项目成果与验收总索引

[RIDE × Request Throttling 一页总览（需仓库权限）](https://github.com/vLLM-HUST/request-throttling-controller/blob/main/docs/PROJECT_INDEX.md)
记录历史请求控制实验的系统责任边界、官方迁移、真机结果、图与原始数据索引，
以及一键回收/报告及未完成项；它不是上述独立 KV/实例控制的收益验收。RIDE 是控制面，Controller 的性能结果单独验收；
CPU/CI 和 payload 检查不冒充实际 NPU 端到端证据。

新增 Controller 见 [Controller 开发与接入指南](docs/guides/CONTROLLER_DEVELOPMENT.md)。

安装部署见 [复用已有 RayCluster 的安装与部署脚本](docs/guides/INSTALL_AND_DEPLOY.md)。

[指定机器一键部署](docs/guides/MACHINE_DEPLOYMENT.md)复用 Ray 官方 on-premise
launcher，再托管管理服务、模型和 Controller。固定提交已完成双 devbox、双
TP1 的 9 次真实生成、管理接管和停止隔离；当时的 0.3.3 集成通过 103 项软件检查，
尚未重跑 NPU。两个 devbox 同属一台物理主机，不代表跨物理主机或性能验收。

## 部署和管理参考

- [CLI 与管理 API](docs/reference/RAY_CLI_AND_API.md) · [部署边界](docs/reference/DEPLOYMENT_POLICY.md) · [验收规程](docs/reference/ACCEPTANCE_PROCEDURE.md)
- [文档导航](docs/README.md) · [系统设计](docs/reference/FRAMEWORK_SPEC.md)

local 模式管理控制器进程，模型由外部提供。Ray 模式可以管理已登记的控制器和模型 Job。管理服务没有内置认证，请限制在工作区内访问。停止实例可能中断在途请求，回收模型前应先确认请求与 KV 排空。
