# .7 P6 性能验收独立审查

**判定范围。** 主矩阵可以测得同一台四卡工作区、同一模型与输入配方下的服务开销及固定宽度容量。正向策略收益、独立冷缓存开销和原版 stock 的交错对照均不能由这套矩阵推出。本次审查时独立回放脚本未发现 .7 正式 seal。当前数值是协议中的窗口数和时间，还没有该候选的性能成绩。144 次请求 ID 的专项验收只证明功能。

| 合同条目 | 需要直接核对的证据和判据 |
| --- | --- |
| P6.1 校准和冻结 | stock 默认和调优各自做独立校准；决定主矩阵倍率的是观测版原生单副本，从 0.5 开始加倍，在首个不可持续点停下，使用上一个可持续 rate。首档即失败或全档成功不能冻结。核对 graph7 的 candidate-registration、bootstrap capsule、binding、frozen 和 freeze-receipt，以及校准原件的摘要。生成器、tokenizer、权重和配置锁定；单个在线 HTTP 请求未保存输入 body 哈希。stock 的 input_sha256 是计划中 ID/index/offset 的哈希。 |
| P6.2 对照 | 三个 seed × 1/2/4 副本 × 九档固定速率 × 四臂 = 324。每个 seed 中轮换四臂起始顺序，实际顺序见 preflight.json。原生臂采用调优代理并附加只读引擎观测类，off 使用同一模型构建，noop 启动只读 KV observer，request 经实际限流层不同 HTTP 入口。后置 stock 原版另跑 81 tuned + 81 default，在各自应用中重放主矩阵原生的同一 81 个窗口，二者之间和相对主矩阵均未交错。每窗需核对模型与 Mod Job、实际端点、epoch、Ready 副本、实机代理设置、模型类、硬件和所有成功 ID。 |
| P6.3 分母、SLO 和成本 | 每窗定时发出 ceil(120×rate) 个 Chat。SLO 是计划到达到完整结束不超过 5 秒。goodput = 按时完整数 / 165 秒，含 45 秒 drain。可持续要求按时完整数 / 全部计划到达数 ≥99%，且成功请求 E2E P95 ≤5 秒。报告所有计划、成功、错误和窗口到期取消。P95 采用最近秩；TTFT 和 E2E 从计划到达起算，含客户端调度延迟。TPOT 是首末非空文本块间隔 / 127，单位 s/token，属于流式块级估计。三类 P95 在完整成功样本上计算，失败与取消留在 goodput/可持续分母中。每窗计量两秒左右一笔集群分配量，积分为 allocated NPU-seconds，包含窗内空闲，不含换臂、启动、编译、CPU、功率或传输成本。 |
| P6.4 预算 | audit.py 按单副本 0.3×、0.8× 的每个 seed，与其匹配的 instrumented native 比较 E2E/TTFT/TPOT P95、goodput 和 accelerator-seconds，取三次成对百分比变化的中位数。两档的框架预算均要求 E2E P95 增幅 ≤5% 且 goodput 损失 ≤5%，off 与 noop 均需满足。高档是预注册的 0.8×，另行显示跨过容量区间各档的真实 P95。stock 对比分别报告，不能用它事后更换预算参照。 |
| P3.2/P3.4 容量共用 | 各 width×arm×seed 的九档必须测齐。统计首个不可持续点之前的最高可持续 goodput，首档失败或全部成功均不算 bracket。容量点的每个副本需占成功请求 ≥5%；还要核对实际跨物理节点。两个主臂 ray-default/ride-off 的 2/1 容量中位比 ≥1.3、4/1 ≥2，4/2 >1。基于离散栅格、120 秒到达窗口，容量仅是本协议估计，不是引擎理论极限。 |
| P6.5 科研策略 | 所有请求均是普通 Chat，request 臂走普通 Chat 分发路径，没有 program_id、多轮异步 Act、Program 排队/恢复、KV 压满条件或单独策略正向收益门槛。策略收益应记 NOT EVALUATED。 |

**已识别的混杂和校验边界**

1. 调整物理模型数量以及 native/managed 形态时可能更换实例和物理主机。同一 managed 模型可跨相邻 off/noop/request 复用，多个窗口使用相同模型输入；stock 单个应用连续执行 81 窗口。三种顺序不是四臂完全平衡的拉丁方。报告相邻窗口实际 actor/host、缓存是否共享和切换。独立种子重复代表三个实验批次，生成器以 seed+index 生成 prompt，144 输入示例的随机键交集为 138、132、138。不能假设统计独立、冷缓存或相同命中率。
2. 客户端没有业务超时；165 秒属于全窗运维上限。客户端结束、超载取消和 Serve Ready 不能证明上个窗口的所有引擎请求都已完全停止。保留 window_expired 和取消后的模型日志。若缺每窗引擎空闲或 worker 完成证据，无法排除超载跨窗干扰。
3. 原 audit.access_counts 拒绝同一 ID 跨多个副本，但同一副本多条不同成功执行记录会被字典合并。独立 review.py 从所有原生 CALL chat OK 行导出 duplicate_native_calls 和 missing_native_calls，另计客户端非成功、服务端却记录成功的调用。这是复核字段，不改变原门槛。原始日志收集源已去除同一行同时出现在两份日志的字节级重复。已用 .6 的首个真实 request 窗做负控，144 条客户端记录完整，独立复核仍显示 144 条副本关联缺失。
4. 三个 stock 顺序批次（主矩阵、tuned stock、default stock）可诊断模型观测类和代理设置在给定顺序下的差异，无法隔离所有缓存、机器布局和长时间漂移。应分别给每个 seed 的值、跨度和中位数。若未完成或宽度未 bracket，保留已测结果及范围，不得宣称最大容量通过。

**复核入口**

- `python3 production/alternatives/9460/audit/performance7/review.py` 检查正式协议、调度生成及已存在的实际 seal。
- `python3 production/alternatives/9460/audit/performance7/review.py --window DIRECTORY` 从七份镜像原件读取计划和终态、物理节点分布、重复调用、分母、分位数和 NPU-seconds。窗口复核仅针对使用该 9460 profile 的原件。独立脚本不调用正式 audit/measure，也不访问设备。
- 代码入口为 `production/ACCEPTANCE.yaml`、`production/serving/{protocol.json,measure.py,audit.py,capacity_arm.py,access_records.py}`、`benchmarks/v01/chat.py` 和 `production/alternatives/9460/study/{supervisor.py,formal.py,shadow.py,stock_archive.py}`。至少 486 ×165 秒 = 22 小时 16 分 30 秒固定测量时间，另有校准、部署、切换、取证和清理。

逐窗图从同一代冻结清单、镜像传输摘要和原始客户端、设备及副本记录重算。每个点对应一次独立实测，仅在该负载有三个不同种子时绘制中位数和范围。JSON 含失败分母和请求归属异常。命令在仓库根目录执行，输出目录由调用者指定。

```sh
python production/alternatives/9460/audit/performance7/plot_windows.py production/alternatives/9460/recovery/generation3/graph7 /tmp/ride-9460-graph7-curves
```
