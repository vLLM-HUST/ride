# 9460 的 P1、P3、P7 独立复核

此处以正式双模型 Job 的证据逐条复核冻结合同。一项断言的子条件尚缺实证时，保留已取得的子条件与具体缺口。重新计算会为未全部通过的合同返回退出码 2。

```bash
qualification=production/alternatives/9460/control/evidence/recovered-9460/metrics6cross
python3.12 production/alternatives/9460/audit/adjudicate.py "$qualification"
```

[逐项结论及输入哈希](adjudication.json) · [真实 Ray submission、安装包发现、业务等待参数](mixed-jobs.json) · [同一应用取消、第三方插件和四卡核销](../study/mixed-evidence/metrics6cross-final-join.json)

`read_mixed_jobs.py` 在专属工作区头节点读取已结束的三个提交、对应的安装包元数据和配置摘要。限流层使用工作区挂载的 .6 wheel overlay。程序另在同一解释器的独立进程构造相同的 HTTP 客户端及等待逻辑，读取四项 HTTP 超时和恢复等待的实际值。它不会启动监听，也不会发送模型请求。实际取消效果来自同一模型的客户端和引擎原件。`adjudicate.py` 核对已安装模块 SHA 与此前业务请求现场身份，汇总两条证据。

取证原命令如下，当前工作区换代后继续使用已归档数据。

```bash
scope=/workspace/home/ride-production-260/mixed-study/ride-9460-private-aaf2ac4617c8/prod-663df79269d35a5a/study
seal=2bc5740861f9a9e1d5d8dac99d724e0bd212bfa6d3c3982399a1d94f26443bf7
job=ride-model-admin-myc-ride-prod-260-4855e2cb7ec241b782705245643ef335-ca94231d
ssh -o BatchMode=yes npc-tohk-209   "kubectl -n coder-workspaces exec -i ray-admin-myc-ride-prod-260-head-vxcw8 -c ray-head -- /workspace/home/ride-production-260/venv/bin/python - $scope $seal $job"   < production/alternatives/9460/audit/read_mixed_jobs.py
```

P4/P6 在独占的两台主机上进行单入口 1、2、4 副本的分流、校准和正式对照。双模型混跑的单次结果只为本次可靠性审计提供证据。各合同断言按各自正式窗口判定。

P7.3 的请求关联已在原始副本日志补证。扩容回执匹配严格的 1 个旧 Actor 和 1 个新增 Actor，使用新增 Actor 所在 Pod 的应用专属日志，在其中复读完成行并校验原始 SHA。HTTP 标识匹配客户端记录的 SSE、轮次、Program 与实际生成 token。导出只含结构化标识、时序和摘要。[三条完整关联](capacity-request-joins.json)

```sh
python3.12 production/alternatives/9460/audit/join_capacity_requests.py "$qualification"
```
