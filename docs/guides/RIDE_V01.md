# RIDE v0.1 工作区工程预览

[Ray-native Instance Controller 的架构、SDK、实机扩缩容证据与复部署命令](../../acceptance/mb3-e0/README.md)

2026-12-04 在 9455 完成真实模型部署、第三方 Mod 状态变更和限流层三组交错实验。门槛、功能、失败记录、逐批耗时和原始请求见[实机验收报告](../../acceptance/report.html)与[机器可读结果](../../acceptance/summary.json)。当前版本可用于复核单工作区控制路径。

## 工作区、资源与兼容性

| 项目 | 实际执行环境 |
|---|---|
| 平台 | admin/myc-ride-v01-four，模板 nvidia-raycluster，Kubernetes namespace 为 coder。外层 Ray 2.56.1 仅提供作业和资源分配。 |
| 推理运行时 | 隔离 Ray 2.60.0、vLLM 0.30.1rc1.dev535+gd2125ea68、torch 2.13.0+cu130，Python 3.12。Ray ingress 超时补丁按文件哈希验证。vLLM 0.23.0 未验收。 |
| 双模型 | Qwen2.5-0.5B-Instruct 和已登记的 7B 模型，每模型一张 A6000。作业内地址为 http://127.0.0.1:18671/ride-v01-dual，RIDE 在本地 18676 端口。 |
| 限流实验 | tm1、tm2、tm4 各自运行单副本四组对照。授权目标 tm3 未分到该工作区。 |
| 工件 | [包摘要](../../acceptance/runs/v01-four-9455/wheel-lock.json)、[回读镜像](../../acceptance/runs/v01-four-9455/ride-v01-images-live.log)、[模型文件](../../acceptance/runs/v01-four-9455/ride-v01-models.log)、[冻结契约](../../acceptance/contract.yaml) |

## 部署、验收、卸载

在仓库根目录执行。需要现有 campus-50032 严格 SSH 配置、同一个 9455 工作区会话、已暂存的锁定工件和两张已授权的可用卡。每次选用唯一的 RUN 并在三个命令中复用。同名已结束的 Ray Job 不可重新提交。服务进程以精确的模型 Job ID 管理独立 Serve 应用。命令会等待并输出对应回执。

```bash
R=acceptance/runs/v01-four-9455
RUN=lifecycle-$(date +%s)
python3 "$R/workspace_lifecycle.py" deploy "$RUN"
python3 "$R/workspace_lifecycle.py" accept "$RUN"
python3 "$R/workspace_lifecycle.py" remove "$RUN"
```

当前已经卸载。分别见[部署回执](../../acceptance/runs/v01-four-9455/lifecycle-1204rc01-deploy.json)、[验收回执](../../acceptance/runs/v01-four-9455/lifecycle-1204rc01-accept.json)、[双模型 HTTP/SSE 响应](../../acceptance/runs/v01-four-9455/lifecycle-1204rc01/chat.json)和[卸载回执](../../acceptance/runs/v01-four-9455/lifecycle-1204rc01-remove.json)。旧的通用 v01-target.json 模板仍需独立填充和工作区身份验收。本轮回执来自上述固定工作区入口。

## 组件与接口

| 入口 | 实际职责和验证范围 |
|---|---|
| ride.runtime.Runtime、ride.serve_model.Adapter | HTTP 管理请求提交条件启停的 Ray Job。模型配置哈希绑定服务 ID 和路由；标准 builder 启动原生双模型，也可指定已安装的 Serve application provider。 |
| ride.sdk.serve.build_application | 按 ride.serve_applications.v1 的包入口查找 builder。模型 provider 绑定固定单副本 Ray LLMServer。限流 provider 绑定 ThunderAgent Serve 应用并转发给模型。 |
| ride.scoped_actions、ride.sdk.objects | 绑定 actor、owner UID、目标、操作和版本。被授权执行端执行变更并独立读回。 |
| examples/queue-budget-mod | 独立 Python wheel。以只读身份观察真实队列、提出 activate，只在权威状态端写入成功后产生动作回执。运行中装载、排队放行、重复动作、单写者配置冲突、Mod 崩溃后仍能生成均有证据。 |
| 官方 KV 和弹性 Mod | 现有 KV native adapter 缺少 active copy。实例控制器拒绝带路径的模型地址。当前组合缺少 KV 真动作和由单一容量写者执行的扩缩回执。 |

SDK 注册方法见[扩展开发文档](RAY_SERVE_PLUGINS.md)，运行顺序和 Mod 状态读回见[事件原文](../../acceptance/runs/v01-four-9455/g2-r1/effects.jsonl)。

## 复算实机性能

```bash
shasum -a 256 -c acceptance/frozen.sha256
shasum -a 256 -c acceptance/runs/v01-four-9455/study-frozen.sha256
python3 acceptance/audit_9455.py
python3 acceptance/report_9455.py
```

报告生成依赖 matplotlib。独立复核只需 Python 标准库。benchmarks/v01/programs.py 生成开放到达 trace，累计真实多轮历史并发起流式请求，Act 等待在模型生成后发生。单请求超时为无限，整体观察窗为 5+180 秒。限流组在 program 终态通过 release API 取回确认。各批次的程序、请求、失败、采样指标、原始分母和 trace 哈希均保留。当前数据覆盖固定 4 / 12 个 program 突发；MB0 至 MB4 的完整发布判据见冻结契约。

### MB0 普通聊天

容量校准在 Ray 默认入口同时提交 24 个 512/128-token 请求，25.712 秒全部完成，估计容量为 0.9334 请求/秒。正式低、高到达率分别为 0.2800 和 0.7467 请求/秒。三组独立交错重复覆盖 native vLLM、Ray 默认和 RIDE 无 Mod；RIDE 通过管理 API / Ray Jobs 部署与 Ray 默认相同的 OpenAI ingress。36 批共 432/432 个请求按时完成。低负载流式与非流式的端到端 P95 配对变化中位数分别为 −7.65% 与 −2.47%，高负载两种模式 goodput 持平。此处仅判定已测性能开销阈值。[逐次原始数据和分位数](../../acceptance/runs/v01-four-9455/mb0-audit.json)

```bash
shasum -a 256 -c acceptance/runs/v01-four-9455/mb0-frozen.sha256
python3 acceptance/audit_mb0.py
```
