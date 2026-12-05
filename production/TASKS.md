# RIDE 内部生产发布检查点 · INCOMPLETE

先在本目录所在的仓库执行 `python3 production/verify.py --offline` 核验合同和原始数据。完整发布资格用 `python3 production/verify.py` 检查，当前返回 3。冻结合同 SHA-256 为 `c17ec4ef3163af4364de49aa24ec92bfe9c6cbdfe94d597d719a1469c7a595d3`，原始提交 35d7005。候选二进制版本和摘要以 [candidate-lock.json](candidate-lock.json) 为准。

## 已经完成的软件工作

- 三种官方插件的 entry point 和 wheel 可从离线安装器核验。Core 0.3.5rc2 限制管理写入口，并允许物理卸载后的对象保留身份、返回 STOPPED。独立 SDK 通过真实 CPU Ray 2.60 Jobs 生命周期和操作幂等审计。
- 在可选 KV 维护目标上，未自然结束的流会封禁该副本后续的破坏性清空，继续允许生成。只有 Serve 替换副本后才可重新做破坏性维护。细粒度复制复用原 KVController、Journal 和 LMCache；软件级回归检查源保留和目标读回。真实模型、复制成本、跨 worker 的状态一致性待验。
- [部署工具](deployment/README.md)、[校准及正式 benchmark](serving/README.md)、[外部开发者](review/README.md)、[可观测性](operations/inspect_runtime.py) 和 [独立审查](review/FINDINGS.md) 可分别执行。
- 真实 CPU Serve Echo 的 Ready 数 0→1→0、Actor/PID 及告警变化见 [状态原件](evidence/p7-live-cpu.json)。旧四卡结果和未通过项见 [原始数据重算](review/evidence/prior-recomputed.json)。

- 两个独立的 Ray 2.60 CPU 节点共享一台 Mac。单入口顺序请求在开启本地优先时 48 次均到同一节点，[关闭后 24/24](evidence/p3-cpu-0.json)。这项对照只检查代理路径，不含 LLMServer 和 GPU。完整硬件矩阵使用 `python3 production/serving/campaign.py "$STATE" --expected-run "$INITIAL_NATIVE_RUN" --manifest-sha256 "$SEAL"`；校准和取 seal 见运行手册。

## 唯一获准的最终硬件环境

9455 Coder workspace `admin/myc-ride-v01-four`。冻结 session、节点、四个物理 GPU UUID、管理及模型端口和模型目录见 [profile.json](deployment/profile.json)。目前存在独立于认证的入口故障。真实部署失败在 SSH banner exchange，未读到 Ray 版本，也未发出部署 [原始命令及退出码](deployment/evidence/deploy-attempt.log)。直接登录跳板成功。跳板相应反向转发端口没有监听，且从跳板到校园 SSH 与目标 Dashboard 均超时，见 [跳板读回](evidence/gateway-readback.json) 与 [后端连通性](evidence/gateway-backend-readback.json)。节点内部根因未知。最小外部操作是恢复指定工作区的一条已授权入口，经该入口 GET Ray Dashboard 的 `/api/version` 能返回实际版本。如果重建导致 session 或硬件改变，先由操作员独立取证并审批新的目标身份。

## 恢复后的执行顺序

1. 读 [部署手册](deployment/README.md)，复核版本、session、四个 GPU UUID、全量模型字节与隔离目录。给本轮使用新的 0700 操作员目录。先执行 identify，再以 dual 默认配置执行 deploy。从公开使用路径实际调用两个模型。
2. 用同一 campaign 的 native shape 独立校准、冻结模型和负载哈希。按 [容量运行手册](serving/README.md) 的交错顺序执行原生、all-off、no-op 和限流层，保存各请求及真实副本访问日志。在一个客户端入口核验 1、2、4 副本以及取消读回。
3. 用 mixed shape 在同一 Serve Application 中并行运行三个 Mod。预先冻结混合负载，执行至少 60 分钟、期间发生控制动作和故障的运行。运行独立审查，保持失败分母和 UUID/PID 记录。P8 在同一候选真实模型上完成外部包全生命周期。LMCache 后端不可用时，前缀复制报告 UNSUPPORTED。
4. 完成真实升级、回滚、定向卸载和四卡核销，再次干净部署默认服务，获取可供授权用户使用的端点。由独立审查者在真实 release 身份下运行全链路并记录。全部达标后才可创建生产标签。任一缺项保留其实际状态。

[逐项证据台账](EVIDENCE.json) 保留合同原文。软件检查可重复执行；已完成的正式窗口不得改写或用后来选择的负载替代。发布包命令为 `python3 production/package.py /path/to/internal-artifacts`，它从 Git 提交导出、解包后复跑 offline verifier，并输出 SHA-256。

完成 mixed 长稳、第三方卸载与最后的断流后，使用 `python3 production/review_live.py --help` 中的入口，把容量目录、混跑目录、SDK workflow、断流 events.jsonl 和两个预先冻结的摘要交给独立审查者。该命令会重算容量、框架预算和 60 分钟事件，并核对 SDK、模型 Job、Serve Application 及引擎中止读回。断流检查在 guarded 模型发生异常后会对其持久封禁破坏性 KV 操作，故应在本代 mixed 维护动作完成后执行。最终重部署、运行中的服务身份、逐卡核销和发布标签另行实机核验。

## 9460 恢复与正式验收

当前核验目标为 9460。每个工作区代际独立取证。第二代双模型通过后，两台 worker 因 host-4 根盘压力被驱逐。第三代已重新核对四张物理 NPU 和两个真实模型。限流、KV、扩缩容的动作与性能仍需按原门槛判定。[最新实机报告](alternatives/9460/report.html)

故障后的恢复顺序为专属四卡重新绑定、双模型、公开 SDK、无 Mod 混合校准、三 Mod 联合混跑及故障注入、定向释放、P6 四卡校准与 324 窗口、独立审计及最终干净发布。协调器通过工作区持久状态防止同时占用四卡。依赖可解性单列，Ray Serve 和 vLLM-Ascend 的现有 FastAPI 声明没有交集。完整门槛、适用模型与证据身份见[硬件变更记录](alternatives/9460/qualification/amendment.json)和[兼容性记录](alternatives/9460/release/compatibility/README.md)。

第三代 .6 的双模型与三 Mod 联合阶段已收尾。同一轨迹 1,997/1,997 项入账，1,996 项完成，故障注入截断 1 个 Program 首轮，后两轮未发。P5 FAIL。原模型 Job 上另行实测排队取消、引擎取消、第三方 Mod 物理卸载后继续生成，并定向卸载 Serve 应用，四张 NPU 驱动均无运行进程。四卡随后交接给独立的 P4 和 P6 Job；当前窗口进度从各 Job 的持久回执恢复。[同一 Job 的核验](alternatives/9460/study/mixed-evidence/metrics6cross-final-join.json) · [四卡运行入口](alternatives/9460/study/P6_HANDOFF.md)

### .7 恢复检查点（9460，2026-12-05）

.7 同应用双模型的 144 个请求均可追溯到原生副本。强制终止 7B 副本后，客户端流失败，在线计数与 SQLite 各记录一次结果未知，新副本完成新请求。独立 7B 校准与正式冻结均已完成。61 分钟三 Mod 混跑在 10:17 启动，冻结摘要为 `1d32989cf46e05906f7a16c8bb65d54a17e141ba5cce95d1a6afc2b05a2f3db3`。长稳结论以完整任务、轮次和动作原件为准。[启动与冻结回执](alternatives/9460/qualification7/evidence/freeze.json) · [恢复顺序与原件](alternatives/9460/qualification7/CONTRACT.md)

P5 / SDK 交回四张卡后，由同代两个待命 Job 接力，重新校准 0.5B。主矩阵 324 窗与补充 stock 162 窗单独记账。中断恢复时，先核对三个身份：9460 私有 Ray 代际、.7 Runtime、正式冻结摘要。逐窗核对客户端、原生调用、设备秒及失败；保留 .6 的负例。[逐项复核和性能解释边界](alternatives/9460/audit/performance7/README.md)
