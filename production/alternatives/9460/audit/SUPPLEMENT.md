# 独占维护窗口的补充机制协议

在 P4、P6 和 stock 实验全部结束、前序所有者明确交还四个空闲 NPU 后运行。优先使用 .6 候选的专属维护部署。指标阈值和已结束的正式结果保持冻结。

| 项目 | 负载与干预 | 独立判据 |
|---|---|---|
| P4.1 | 全新 inactive 限流层，确认零 active、waiting、Program。只发一个有唯一 Program ID 的真实请求。等待控制状态显示 waiting=1，再由绑定的唯一写者激活模型。 | 实际等待期间没有首 token，副本 active 请求为零。核对动作 ID、原始版本和绑定模型 Job。客户端首次正文在动作提交之后，得到对应 SSE ID、终止标记和真实 usage；Program 可读，随后 release、等待和活动计数归零。 |
| P7.1 | 同一个具名 Program 的两轮间，通过原生 GET /programs 只读采样。 | 读到精确 Program ID、已安装三 Mod 的真实 Job、两个模型的实际部署与 replica/actor/node、Ray State API 报告的同一节点资源、已提交动作 ID。只导出白名单字段。 |
| P7.2 | 模型保持运行，在故障目标已核验的情况下让本次 KV Mod 的 Actor 退出，并在重新登记前读状态。另定向停止本次 Request Job，在端口确实不可达时读状态，然后用同一不可变配置启动新 Job。 | 观察 FAILED Controller、真实不可达的请求遥测、对应告警，恢复后在同一 Runtime 与应用读取撤销告警。扩缩容偏差和恢复已有正式窗口的八次真实观察。 |
| P1.4 | 在真正的 Ray Serve LLM 应用上启用原生的 autoscaling_config；固定其他配置，先完成真实推理。以已安装的 SDK 构造唯一的外部写者。 | Dashboard 给出启用的实际配置、目标数和 Ready 副本。SDK 拒绝双写。不更改任何共享配置，读取前后同一模型、目标数、Actor和配置；再次实际生成，定向卸载。 |

补充窗口属于功能评测，不用于提高正式 61 分钟的成功率。错误、无回执及中止均归档。默认的最终对外服务在这些测试卸载且资源核销后单独部署。

## 执行与复核

由独占维护负责人执行。取得前序四卡全部终态与交接回执后，先使用现有的 Runtime 启动一个新的双模型应用，再运行补充机制。补充结束后停止该应用及精确所属管理 Job，确认专属集群空闲，才开始 P2 的标准化干净复部署。对外持久实例使用全新的 campaign。

```bash
area=production/alternatives/9460
run=ride-9460-private-aaf2ac4617c8
runtime=4855e2cb7ec241b782705245643ef335
manager=ride-9460-control-4d79cf4d139d84935836
wheel=a4b5b14152689bb6f213516013d2c367a4898efc73e595cb09b636b9cf3a9df0
dual=(--expected-runtime "$runtime" --expected-generation "$run" --model-7b /workspace/home/ride-production-260/models/Qwen2.5-7B-Instruct --profile three-mod --binding-revision maintsix --request-metrics --engine-geometry --engine-sampler --request-wheel-sha256 "$wheel")
python3.12 "$area/control/operate_dual.py" start "${dual[@]}" > "$evidence/model-start.json"
python3.12 "$area/control/operate_dual.py" status "${dual[@]}" > "$evidence/model-ready.json"
model_job=$(jq -er .job_id "$evidence/model-start.json")
check_model=(--expected-runtime "$runtime" --expected-run "$run" --expected-model-job "$model_job" --require-request-metrics --require-geometry --require-engine-sampler --request-wheel-sha256 "$wheel")
python3.12 "$area/study/operate_mixed.py" check "${check_model[@]}" --operation maintsix-check > "$evidence/binding.json"
scope=$(jq -er .result.run "$evidence/binding.json")
python3.12 "$area/study/operate_mixed.py" single-program "${check_model[@]}" --operation maintsix-program
python3.12 "$area/study/operate_mixed.py" native-writer "${check_model[@]}" --operation maintsix-native
python3.12 "$area/audit/collect_supplement.py" "$run" "$scope" "$model_job" --output "$evidence/raw"
python3.12 "$area/audit/verify_supplement.py" "$evidence/raw"
python3.12 "$area/control/operate_dual.py" stop "${dual[@]}"
python3.12 "$area/audit/check_retirement_inventory.py" "$run" "$manager" "$runtime"
python3.12 "$area/control/operate.py" stop --expected-run "$run" --expected-management-job "$manager"
```

`evidence` 是本机全新的操作记录目录。首次模型启动会异步返回，需等模型 Job 达到 Ready 后保留真实生成的状态回执。如有失败，先核对应用与作业身份、设备和仍在运行的 Mod，再执行精确清理；每个实际运行和独立读回各自保留。
