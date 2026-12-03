# 9455 实机证据

所有时钟以记录中的 Unix 秒或日志注明的 UTC 为准。每个 paired-tm*/ 目录是一张独占 A6000 上的完整独立重复。native 为独立 vLLM 服务，ray-default 为 Ray OpenAI ingress，model 为 RIDE 固定副本 provider，controller 为同一 provider 上增加限流层。MB0 的 model 单独通过 RIDE Runtime/Jobs 启动标准 Ray OpenAI ingress，和配对限流实验中的 model 构造方式不同。

- study-frozen.json、study-frozen.sha256、trace-*.jsonl 固定三组 program 实验。请求的 first_token / arrival 均相对同一单调时钟。
- paired-tm*/ 下的 requests.jsonl 和 programs.jsonl 保留所有到达。*-metrics.jsonl 为实际引擎计数及限流层观察。没有暴露的指标缺省。*collection.txt 或 *retrieval.txt 包含远端证据文件的哈希，collect.py 解压后逐一校验。
- mb0-capacity01 保留模板 token 计数失败。probe_tokenizer.py 在相同镜像验证返回类型；mb0-capacity02 使用 input_ids 后校准。mb0-formal-* 保存独立三次对照。固定到达时间与 SLO 在每个 run.json 内。
- dual-r9 与 lifecycle-1204rc01 保留双模型 API 回执。g2-r1/effects.jsonl 为独立 Mod 真实读回和故障时间线。cancel-check01/effects.jsonl 保留隔离的完整→断开→完整请求与引擎计数。
- ride-v01-*.log 为 Ray Jobs 原始日志。启动、校准和失败回执按提交名保留；某些诊断 Job 会在子步骤报错后正常退出，须同时检查响应、动作、分母和错误记录。
- wheel-lock.json 锁定 Ray 2.60 环境，wheels/ 包含本地构建的 RIDE、限流层、第三方 Mod 和固定上游源码包。镜像与模型权重由指定工作区提供，未上传到实验归档。
- 当前可执行生命周期入口为 workspace_lifecycle.py；独立复算入口在仓库 acceptance/audit_9455.py 和 acceptance/audit_mb0.py。实验运行使用 Jobs API 和既有工作区会话，历史作业 ID 限一次使用。

设备清单依照 GPU UUID 核对。前三组实验仅调度到 tm1、tm2、tm4。未使用 jm 运行模型。长回放和 SWE 质量不由本目录验收。
