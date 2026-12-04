# MB3-E0 与比较范围

E0 使用两张独占 A6000，每个 LLMServer 副本一张。固定单副本 ingress。镜像、模型、SSH 和隔离 Ray 2.60 环境复用上一轮 9455 的 BOM。目标必须从管理端 GET /api/serve/applications/ 返回值发现。动作返回 200 只算 ACCEPTED；每次收敛必须独立核对 target_num_replicas、RUNNING 副本身份和数量。缩容时检查真实请求所属副本、流结束和实际 token。再检查被释放节点的显存、Ray 可调度资源及停止 Controller 后的真实回复。

性能子实验使用 bench-plan.json、四条已留存的 trace 和 benchmarks/v01/programs.py。同机顺序执行三组交错重复。一次独立校准比较六组原生参数，依次按按时完成数、已预留 GPU 秒和 Program P95 选择。正式比较固定 1、固定 2、最佳原生配置和独立 Actor 策略。每个 program 三次真实生成，Act 为实际异步间隔。两波开放到达共 24 个，所有路径使用相同观测 middleware，不参与路由或放行。固定同一 36 秒到达窗、34 秒清空窗和 30 秒 Program SLO。GPU 秒为从客户端测量起点对 2 减去 Ray 可用 GPU 数积分，包含已预留但仍启动中的 GPU；初始应用部署时长另列。两次突发是 MB3 的一个子实验；未覆盖完整 S1–S4 和跨轮 KV 安全。缩容使用明确启用的请求级语义。
