# RIDE v0.1 工程预览 · 2026-12-04

本次交付锁定 [验收契约](../../acceptance/contract.yaml) 与[原始规格](../../acceptance/RIDE_v0.1_spec.html)。当前运行结果见[报告](../../acceptance/report.html)；G0 尚未通过。本版本尚无经真实模型验收的 v0.1 部署地址。

## 复用、架构与缺口

| 组件 | 实际入口及职责 | 尚待验收 |
|---|---|---|
| RIDE | ride.runtime 接受条件 start/stop，提交 Ray Job。新模型适配器 ride.serve_model 读取固定哈希的配置，经 build_openai_app 绑定模型；服务就绪探测核对完整模型目录。 | 目标集群启动、取消、异常退出后孤儿应用对账、重部署。 |
| Ray Serve LLM | 应用拥有独立路由；Serve 数据面承载流式 token。双模型与四副本分两个 profile 执行。限流旧 HTTP 网关仍转发 token；该路径不能证明原生 ingress 执行 Admission。 | 原生 Program hook、分配日志和 GPU 镜像相容性。 |
| RIDE SDK | ride.controllers 注册独立进程，ride.model_services 注册模型服务，ride.serve_applications.v1 注册 Serve 应用。三种入口的入参分别是服务配置、模型配置、应用 options。 | 调度器加载与策略真正改变行为要分别验证。 |
| 动作执行 | ride.scoped_actions 从操作方固定的 Mod endpoint 拉取 intent；检查写者、目标、参数、超期、对象版本。权威状态端提供原子幂等回执，执行器再独立读回。缺失证据返回 UNKNOWN。 | 全局单写、凭据隔离及 Mod crash 降级需部署验证。目前约束范围是单个受信执行器配置，不覆盖绕过执行器的旧管理入口。 |
| 第四个 Mod | examples/queue-budget-mod 是独立 wheel，只导入公开 SDK。观察队列并提议启用一台已 Ready 的备用实例；没有写 token。 | 真机状态变化、排队和恢复。 |
| KV | 现有 kv-controller 包含 native_backend、lmcache 和 tokencake 适配；目标镜像没有本轮可证明的 KV 操作接口，当前配置按 UNSUPPORTED 处理。 | 目标副本上真实预热完成及复用/重算读回；没有执行迁移。 |
| Elasticity | 复用 instance-controller 和 RIDE 实例状态/生命周期。 | Ray 单写所有权、Ready 变化、停止路由、排空和恢复。未启动任何 autoscaler。 |

## 部署、验收与卸载

在已有、归属确认、隔离的标准 RayCluster 内执行。先安装本次三个 wheel；它们与已发布 0.3.4/0.1.5 名称相同，按 [SHA256](../../acceptance/runs/v01-preflight/wheels.sha256) 校验，仅安装在本次隔离环境。管理进程、Ray Job driver 与对应副本均需安装匹配依赖。原生参考栈需 Ray 2.60.0、目标 vLLM、实际模型只读目录及已验证的无限等待语义。官方 Ray 2.60.0 只在本轮通过构造检查；随附最小超时补丁及其回归测试，须在独立镜像验证。旧镜像 digest、模型和 fork 身份见 [BOM](../../DEPLOYMENT_BOM.yaml)。

从 acceptance/v01-target.json 复制本次 plan。填入经平台核实的 workspace、owner、cluster、namespace、template、Ray Jobs URL、RIDE 地址及 management_run_id。现有 RIDE 管理进程需通过带本次模型插件的安装启动；现有 Serve proxy 需由该工作区专用，且已配置并验证无限业务 timeout。为本次运行分配独立名称、路由和端口。examples/serve-dual.json 或 serve-four.json 中替换 HEAD_ADDRESS、模型目录与应用 id；使用各进程均可读取的绝对路径，重新计算配置 SHA256。最终绑定设备和镜像后才将现场 plan 设为 FROZEN。CLI 中管理 URL 必须与经核实的工作区一致。先读回计划、哈希与运行环境。仓库自带的 BLOCKED plan 不能执行线上变更。

从仓库根目录运行，PLAN 指向现场固定的计划，EVIDENCE 指向新的本轮目录。清理复用部署时的目录和同一计划。SDK 写凭据只给可信执行器。

```bash
PYTHONPATH=src bash scripts/one-click.sh v01-deploy "$PLAN" "$EVIDENCE"
PYTHONPATH=src bash scripts/one-click.sh v01-accept "$PLAN" "$EVIDENCE"
PYTHONPATH=src bash scripts/one-click.sh v01-cleanup "$PLAN" "$EVIDENCE"
```

部署核对 workspace 并经 RIDE 条件启动模型 Job，检查模型目录。验收向实际 OpenAI API 发请求，保留响应和流结束；本入口覆盖双模型子门槛。对四副本另执行 acceptance/verify_v01.py 的 replicas、sample、distribution，按客户端 ID 连接服务端日志。取消传播还需新增实机断言。清理只停止捕获的精确 Job，确认该 Job 终止、对应应用和路由消失；若 Job 被强杀且遗留应用则清理失败，须人工核对对象身份，无全局 shutdown。dry-run 参数仅用于本地命令/哈希校验。

## Microbench 与证据

benchmarks/v01/programs.py trace 生成固定 seed 的开放到达序列；calibrate 读取本地固定 tokenizer、按单调时钟提交真实流式请求、携带真实助手输出和新观察，结束生成后再开始异步 Act。可指定块长度、轮数、到达率、Act、Chat 比例与重写续轮前缀。请求 CSV/日志中的模型、引擎和底层状态应与日志交叉核对；客户端缺少的字段保留 null。正式实验当前关闭：未校准 B、T、SLO、arrival/drain、静态 cap、Ray 调优参数。现有驱动用于流式校准，非流式功能验收在独立探针；正式 MB0 双模式、MB2/3 动作关联、资源占用采样及 MB4 全故障矩阵仍需集成。未运行的性能指标无图、无中位数。

```bash
python3 benchmarks/v01/programs.py trace --trace /tmp/ride-v01-calibration.jsonl --seed 42 --count 8 --rate 1 --act 2
python3 benchmarks/v01/programs.py calibrate --trace /tmp/ride-v01-calibration.jsonl --out "$NEW_RUN" --base-url "$MODEL_APP" --model "$MODEL" --tokenizer "$MODEL_PATH" --arrival "$ARRIVAL_SECONDS" --drain "$DRAIN_SECONDS" --deadline "$PROGRAM_DEADLINE"
```

原始契约的 MB0–MB4 为最终门槛。校准与正式各自保留独立输入和哈希。formal_seeds 使用 120401、120402、120403，配对顺序已写入 workload.json。没有已验证的数据不得换场景作结论。
