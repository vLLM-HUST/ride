# P1 运行时故障专项

使用独立 loopback Ray 2.60.0、生产 Core 0.3.5rc2 和一个资格测试 Mod。真实 RIDE 管理 API 启动两个连续的 Ray Job。整个测试集群只有一个 CPU、没有加速卡；只访问本次临时目录和本机端口。达到故障注入条件时，资格 Job 把实际文件写入、flush 和 fsync 后，以退出码 75 终止自身。RIDE SDK 的 Journal 在外部动作前持久化了 UNKNOWN 意图，回执尚未提交。替换的 Job 使用原 Journal 与物理文件。此测试不会安装到服务环境或修改生产组件。

| 操作 | 实测 |
|---|---|
| 无权管理、无权执行 | HTTP 403，文件和 Journal 快照不变 |
| 错误 Job 停止、错误 owner UID、陈旧 resource_version、同一 operation_id 写入不同 payload | HTTP 409，文件和 Journal 快照不变 |
| 完成的 operation 在同一 Job 和替换 Job 重放 | 原回执一致，文件没有重复行，Journal revision 只增一次 |
| 在文件 fsync 与写回执之间退出，再发同一 operation | 原 Job FAILED，替换 Job 返回 HTTP 409 UNKNOWN，物理效果共一次，原操作无成功回执 |
| 定向清理 | Dashboard 读回替换 Job STOPPED；独立 cluster 已关闭 |

[逐操作 HTTP 与直接物理读回](evidence-02/events.jsonl) · [实际文件](evidence-02/effects.jsonl) · [SQLite 原始备份](evidence-02/journal.sqlite) · [安装文件与锁定产物逐字节比对](evidence-02/installed-core.json) · [独立复核](evidence-02/independent.json)

在配有 Ray dashboard 的 2.60.0 和锁定 Core 的独立 Python 环境中，从本目录运行。output 需为尚不存在的路径。

```sh
python run.py output dist/ride_p1_journal_probe-0.1.1-py3-none-any.whl
python verify.py output dist/ride_p1_journal_probe-0.1.1-py3-none-any.whl
```

本项提供运行时权限和外部动作持久化语义的实证。NPU、模型持续服务和 Ray 原生 autoscaling 冲突均由各自的实机样本验收。首次测试的事件保留在 evidence-01；第二次加上 namespace 自读回与数据库归档。
