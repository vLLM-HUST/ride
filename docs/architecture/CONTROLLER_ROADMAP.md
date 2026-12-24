# RIDE 与 Controller 项目统一路线图

更新于 2026-12-24 · [中长期规划](../PROJECT_PLAN.md) · [职责边界](INDEPENDENT_CONTROLLERS.md) · [验证契约](CONTROLLER_EVALUATION.md)

**先验证多轮准入，再验证缓存路由。** 两者都有特定负载下的端到端正结果。当前最值得回答的问题是，保持相同的会话分组和起始预算，在线调节能否超过调优后的固定上限，同时让新会话及时获得首轮服务。

## 已经测到了什么

以下数字按原报告的设备、版本、负载和比较对象解释。整批耗时、单请求尾延迟和满足 SLO 的吞吐分别判断。实验分支的结果不自动适用于已发布包。

| 方向 | 有效范围 | 反例或尚未证明的部分 |
|---|---|---|
| 请求管理 · RTC / ThunderAgent | [四副本高 KV 压力](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/controller-9455-a6000-20261128/README.md)，192 个程序，交换顺序两对整批加速 2.17×、2.25×，每臂完成 576/576 请求。[35B 重复回放](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/controller-r8-20261122-repeat/README.md)也观察到批次缩短 | 前者首轮 TTFT P95 从约 205 秒升至 286、277 秒。[48 并发预算实验](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/controller-35b-c48-budget-20261126/README.md)中收紧静态预算也能比默认限流层快 2.09×，各配置仅一次。现有对照不能分离动态预算的贡献 |
| 请求管理 · CONCUR | [14B 调优实验版](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/concur-14b-tuned-20261205/README.md)在一个冻结负载上整批耗时从 796.77 降至 579.74 秒 | 未触发缩窗。尚不能归因于自适应调节，也不能外推至正式包 |
| 请求管理 · Prefix Router | [35B SWE C4 eager 诊断](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/tech-outcomes-20261117/prefix-router/README.md)中独立插件相对随机路由，三轮 TTFT P95 均值下降 36.98% | 输出吞吐变化 −0.56%。需对照原生前缀亲和，不能归为 RIDE 的吞吐增益 |
| 请求与 KV · 缓存感知路由 | [KV Controller 0.1.6 实验版](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/kv-controller-routing-20261119/README.md)，双 A6000、0.5B、48 程序三对，整批耗时中位下降 14.71%，吞吐提升 17.25% | 24 程序仅下降 4.35%，未过该实验 5% 门槛。路由用复用估计修正负载，没有证明跨副本搬运有效 |
| KV 管理 · 预热与保留 | [24 程序预热](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/kv-controller-swe-smith-20261114/README.md)两种顺序仅缩短 1.51%、2.07% | TokenCake 组合虽减少 Prefill，整批反而慢 8.36%、16.37%。[单卡回放](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/shared-kv-replay-20261221/README.md)不能替代跨副本状态恢复 |
| 实例管理 · 扩缩 | [Instance 0.1.12.dev3 实验版](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/instance-controller-scaling-20261120/README.md)相对固定两副本，单峰 P95 降 23.4% | 双峰 P95 升 0.3%。两轮平均预约 2.085、2.060 均超预算 2，每种仅一对，未实现时延和资源共同达标 |
| 工作流 · 真实 Agent | [单任务六次执行](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/blob/6da0b83d7a20292ad764aade3e189cfd358a5e12/reports/request-throttling-real-agent-single-task-20261124/README.md)覆盖真实评分链路 | 均未通过评分。不能从回放提速推出任务成功率或生产率提升 |

## 下一步按什么顺序做

本表只排 RIDE 联合验证顺序。P0 是当前问题，P1 依次复验，P2 等待明确依赖。独立仓库保留各自排期。

| 优先级 | 交付对象 | 下一次能改变判断的对照 |
|---|---|---|
| P0 | [RTC](https://github.com/vLLM-HUST/request-throttling-controller/issues/15) 多轮准入 | 同亲和与到达计划比较原生、校准静态、在线。后两者同初值，分别统计首次调节前后、未获首轮的程序、整批完成与 SLO 达标产出。CONCUR 作为同问题的对照 |
| P1.1 | KV 路由 | 固定副本，用同入口对照 P2C、原生前缀亲和、会话亲和与负载修正。复测高低共享及热点，核对实际重算、整批耗时和尾延迟 |
| P1.2 | Instance | 先调 Ray Serve 原生扩缩，计入下令到首单的延迟。以固定容量和等资源预算复测长峰、短峰、双峰，检查排空与释放 |
| P2 | KV 数据动作与多控制器协同 | 先证明目标能续跑、源能释放、恢复比重算划算。仅在独立策略组合发生可重复冲突时再做联合策略 |
| 待立项 | 模型版本与 LoRA、并行拓扑、工作流 SLO | 先给出真实需求、现有运行时缺口和强基线。暂无联合收益结论 |

## 接入进度与专项边界

- RIDE 已合入[机器部署](https://github.com/vLLM-HUST/ride/pull/4)、[原生路由](https://github.com/vLLM-HUST/ride/pull/5)和[开发示例](https://github.com/vLLM-HUST/ride/pull/6)。[开发规范提案](https://github.com/vLLM-HUST/ride/pull/17)和[部署提案](https://github.com/vLLM-HUST/ride/pull/18)按各自合并状态追踪。SDK 管理发现、配置和生命周期，沿用 Ray Serve 的副本执行路径。
- [单轮准入示例](../guides/ADMISSION_MOD.md)与多轮程序预算分开评估。[GenNova KV 视图](../../src/ride/native_kv.py)提供选路信息，不能证明物理复制。[MORI 示例](https://github.com/vLLM-HUST/ride/pull/16)的接入不代表收益。迁移对照未见稳定提升，仍需单独验证异常恢复和相对原生的策略收益。
- PD 专项独立跟踪。模型加载需分开核算上游传输、本地缓存判断和动态选源。扩缩链路跑通后仍需验证供体干扰与集群达标吞吐。原生并发调优后再比较互借与固定等待，暂不推荐默认开启。受限实验明细保留在所属仓库。

## 历史快照 · 2026-11-06

以下保留当时的版本、验收和失败记录。“当前”和“下一项”仅指该次快照，后续优先级以页首为准。

### 项目对齐表

| 项目 | 责任 | 本轮实际进度 | 下一项 |
|---|---|---|---|
| ride | 公共SDK、注册发现、模型/Controller生命周期与Ray执行 | SDK0.3.4 7551ee5：统一对象/版本/条件动作与持久回执，90项Mac及实际Coder Linux软件检查通过，新Linux CI通过；[PR #2](https://github.com/vLLM-HUST/ride/pull/2)已合入main；模型插件[PR #3](https://github.com/vLLM-HUST/ride/pull/3)亦已合并，机器部署见[PR #4](https://github.com/vLLM-HUST/ride/pull/4)，具体合并状态以PR回执为准 | 为Instance完成新版真实Ray/NPU资格；其余对象域暂不并行铺开 |
| request-throttling-controller | 原有限流、多轮任务语义与请求排空 | 0.1.2 7ad7b12：Instance对象视图及版本化activate/drain/remove接公共SDK；107项Mac及Coder Linux通过、4可选跳过；原ThunderAgent核心不变；GitHub CI付款/额度导致未启动 | 本阶段作为共同配置，不改策略；SWE/B1暂停，非空Router恢复仍不支持 |
| [instance-controller](https://github.com/yancanmao/instance-controller) | 副本策略与扩缩协调 | 0.1.6 08f85c0：实际控制循环使用版本动作、丢回复后查原回执、排空进展重新采样、接收方世代替换拒绝；43项Mac/Coder Linux及Linux CI通过，策略公式未改 | 唯一研究主线：容量/启动/工作量资格，再做成熟策略匹配对照 |
| [kv-controller](https://github.com/yancanmao/kv-controller) | KV策略、后端能力与动作验证 | 0.1.4 a3a134d：Instance成员对象及原子条件动作、Job绑定与单向排空；45项Mac/Coder Linux及Linux CI通过；当前后端copy=false | 研究顺序第三项；本阶段保持原能力，真实KV与r19失败仍开放 |
| ride-cooperative-controllers | 历史来源与集成证据 | 保留原件，不再添加正式策略；r19失败不重标 | 供迁移比对，不维持第二份开发计划 |
| ride-website | 解释架构与真实验收范围 | 本轮不发布 | 后续明确授权后，依据实际结果更新 |
| gennova-d | GenNova 集成，复用公共 RIDE 与独立 Controller | 外部模型插件与公共 SDK 兼容验证 | 固定依赖升级及 GenNova Ray/NPU 资格仍未执行；项目任务在下游维护 |

### 里程碑与验收

2026-11-06 新优先项（本对话）：机器部署基础底座，先 RIDE，后 GenNova。
`codex/devbox-deployment` 独立 worktree 实现 `machines-*` 入口，复用官方 Ray
launcher 与公开 SDK。30ec6a4 冷启动两个 devbox/两个 TP1 vLLM 与请求 Controller，
3a4adde 管理重启入口保留模型和已有 program，合计 9 次真实生成；7 个 Job 与
两个临时工作区已归档清理。两个 devbox 同物理宿主，性能未运行。
历史 0.3.3 安全修复组合通过软件检查；本次合并候选包含 0.3.4 公共对象和模型插件，
118 项软件及 CLI/构建检查通过，最新组合尚未重新上卡。见[验证清单](https://github.com/vLLM-HUST/vllm-hust-benchmark/blob/427c452767d6f7a820da96f4de70dcca786198d8/reports/ride-control-plane-20261106/source/evidence/machine-deployment-20261106/summary.json)。
GenNova 尚未消费该入口；单模型跨机器及跨物理主机另验。
该项不改写下方已有 Controller 软件、功能和性能实验的状态。

- [x] M0：独立仓库、公共RIDE开发范式、设计与架构图、中长期规划落盘。
- [x] M1（软件）：轻量SDK、原子条件启动/停止、操作身份与未知不重投；必要既有部署修复合并，原工作树未覆盖。
- [x] M2（软件）：独立实例Controller安装/插件发现、Ready后激活、准确Job停止、工具等待及双排空回归。
- [x] M3（软件）：独立KV包、后端接口、不支持动作前拒绝、UNKNOWN重启保护、源与目标覆盖验证及来源逐SHA。
- [x] M4（软件）：既有请求仓库的独立托管入口接公共SDK；事前声明模型池激活/排空/移除；旧任务续轮不被新任务等待阻塞；未知结果不猜排空；固定原版调度源逐SHA。新入口采用保守全局排空，原入口不替换；不宣称性能等价或原版运行态恢复。
- [x] M5.1（有界功能）：r36标准安装、独立Ray Jobs、身份/日志、三个Controller停止恢复、管理服务受控重启接管通过；限流层仅空状态重启，不含非空Router恢复、未知动作恢复或多副本高可用。
- [x] M5.2（功能）：r35两个Qwen3-0.6B模型，11次真实生成、4个任务/3个两轮；输出继承、稳定1→2→1、工具等待和排空通过；仅启动两个模型且原A保留，KV copy不支持前拒绝。没有答案正确率、真实KV复制或性能结论。
- [x] M5.2补充：r37新启动模型B经限流层实际承接新任务两轮，原A两个请求仍生成；缩回A后新任务两轮通过。9次真实生成、4个两轮任务，后端归属及输出继承已逐原件核验。r35/r36仅直连B的历史边界保留；r37是功能负载，无性能结论。
- [ ] M5.3：在已存在且明确支持的后端上验证真实KV动作/目标续轮/源保留。r19主动复制失败仍开放，不以扩大后端种类代替解决。
- [ ] M6：按[效果验证契约](CONTROLLER_EVALUATION.md)固定同条件完整批次、强基线、至少三组交替重复和留出；收益、负结果与开销分别报告，最后按明确授权发布。契约完成不等于实验完成。

### 历史验证证据与边界

来源、逐轮原始结果摘要、失败及负结果已按组织规范迁存到[固定路线图快照](https://github.com/vLLM-HUST/vllm-hust-benchmark/blob/427c452767d6f7a820da96f4de70dcca786198d8/reports/ride-control-plane-20261106/source/docs/architecture/CONTROLLER_ROADMAP.md)。[迁存清单](https://github.com/vLLM-HUST/vllm-hust-benchmark/blob/427c452767d6f7a820da96f4de70dcca786198d8/reports/ride-control-plane-20261106/manifest.json)记录原提交、原路径与SHA256；SDK早期软件记录及来源清单见[同目录原件](https://github.com/vLLM-HUST/vllm-hust-benchmark/blob/427c452767d6f7a820da96f4de70dcca786198d8/reports/ride-control-plane-20261106/source/docs/evidence/)。原字节保留，活动任务仍只由本表维护。

旧r19主动复制失败仍开放，非空Router恢复、跨服务一致快照、多副本高可用、真实KV动作与完整收益验收未完成。历史功能和软件结果不能外推新组合的硬件或性能资格；历史失败不重标，网站未发布。未知归属的资源和其他研究聊天保持独立。

### 2026-11-06 代码审查整改

本轮只做软件整改，不启动云端/NPU。审查六项负例原件保存在私有`runtime/code-review-20261106-r1/`，不回写旧结果。

- RIDE0.3.3：管理状态独占写锁、关闭后接管、持久写入与严格显式条件停止；Journal支持动作回执和业务状态同事务完成。
- Instance0.1.5：修复放置结果覆盖决策函数；自动控制前检查新能力，校验准确Job回执，停止确认后幂等移除Request/KV绑定。
- KV0.1.3：HTTP生命周期与copy/prepare绑定准确Job；排空单向转换、退役Job保护；可信COMPLETED旧记账恢复，UNKNOWN继续阻塞。
- Request0.1.1：迟到激活不撤销排空，退役Job不复活，同Job重复移除幂等；原调度核心及无限业务等待不变。

四仓固定源码前后逐文件SHA不变，本地标准检查通过：RIDE82、Instance39、KV43、Request105通过/4可选跳过；CLI/安装CLI/构建通过，跨包正常及丢回执协作通过。RIDE、Instance、KV新版Linux软件CI通过；Request新版CI因账户付款/额度未启动；该次执行时组织数据review仍开放，现有公开记录已按上方清单迁存benchmark。最终源码与完整命令/日志存于私有`runtime/review-fixes-20261106-r1/final-software-receipt.json`，不发布原始环境。旧NPU0.3.2/0.1.3等结果不升级为新版本通过。该轮尚未实现通用对象schema及状态版本/CAS；后续软件进展见下。跨服务一致快照、真正UNKNOWN结果的外部核销、真实KV动作仍未完成；M5/M6硬件及收益边界保持。

### 2026-11-06 公共对象与条件动作：Coder软件资格

RIDE0.3.4/Instance0.1.6/KV0.1.4/Request0.1.2已分别提交，固定源码在9443标准CPU工作区`myc-ride-contract-1106-r1`完整运行原`tools/check.py`：90/43/45/107通过（Request另4可选跳过），CLI/安装CLI/构建及跨包CPU协作用例通过；源文件前后SHA不变。仅Instance成员视图实际接入，不以schema列出其他kind表示其功能已完成。动作身份/版本检查、本地转换与回执在接收方同事务提交；跨服务不原子。调用方UNKNOWN只查原回执，404不重投；排空另取实时观察，观察值不由成员版本冻结。

本轮0NPU、0模型/业务请求，实际Coder软件通过不等于新版Ray/NPU模型资格。模板CANN PYTHONPATH注入和pip依赖警告保留；另以`python -I`核已安装SDK无CANN路径且不导入Ray/Torch/vLLM/FastAPI。SSH曾返回Exceeded MaxStartups后恢复；首次上传脚本在远端语法检查失败，已证明目标不存在后仅修传输脚本，输入包/产品源码/绝对截止不变；两个运维回归通过，旧失败不重标。

43份原始回执逐文件SHA归档。临时工作区、Pod和专属PVC/PV已按精确ID确认全部删除，后备清理监控已退出；收尾回执见主计划与私有`runtime/state-contract-20261106-r1/`。下一项先在现有成功部署入口验新版独立Ray Jobs和真实扩缩/故障链，再补RuntimeState/ResourceBinding等确有使用者的对象视图；真实KV复制、外部UNKNOWN核销、跨服务一致快照、多副本高可用和收益对照仍开放。该次执行时网站未发布、PR未合并；当前合并状态见本表PR链接。
