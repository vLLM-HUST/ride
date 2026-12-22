# R12 联动试验

对应 [引擎](https://github.com/vLLM-HUST/vllm-hust-engine/tree/codex/r12-joint-qualification-1222/model-profiles/r12/experiments/ride) 和 [RIDE 控制器](https://github.com/vLLM-HUST/ride/blob/codex/r12-joint-qualification-1222/examples/r12_controller.md)。两仓保存相同的 [测量摘要](r12_results.json)。试验基于冻结包的独立进程和实测版本的 RIDE SDK，后续抽取的跨仓接口另经软件验证。没有切换产品默认策略。仅 9B 的 4.1 延期。

## 判读

- HLE 固定 16 并发，按各臂完成 token 数除以各自耗时。35B 和 9B 为同序前 48 题，Intern-S2 为 200 题。control 指原 B1。scores 的两个数字依次为答对和未决，未决保留在分母内。null 表示未取得成绩。跨版本和小样结果均不能拼入正式五项。
- GDN 列切分在双卡合成负载逐值一致。模型上 35B 吞吐增加 1.94%，9B 增加 0.59%，但 9B 排空前的 48 行重放间隔变长。Intern-S2 吞吐下降 2.01%，相对原 B0 为 1.8953 倍，答对数由原 B1 的 27 降至 22。该方案不具备跨模型默认启用条件。
- 9B 32K 保留首窗及完整排空。mix4096 平均首 token 缩短，五窗 P95 和 P99 比均超 2。turns 虽把两项比值降至 1.548 和 1.763，最慢窗口 P99 却由 24.69 增至 25.58 秒，吞吐下降 5.62%。不得按比值改善宣称绝对长尾改善。
- C24 采用相同的 60 秒热身和 300 秒闭环，再排空。两卡分别按时间加权再取均值。相对同准入原图，增加 72 行图后 P95 从 5.15 降至 4.47 秒，但吞吐和利用率下降。单次 80.0047% 不证明稳定达标。

原包三模型 HLE 均低于 2 倍。另有 9B 长上下文稳定性、利用率和 Intern-S2 独立参考未通过。未获发布授权。
