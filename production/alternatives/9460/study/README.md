# 9460 原生模型校准入口

在仓库根目录使用 Python 3.12。入口将内容寻址的工具包送入已获授权的 Coder 工作区，通过该工作区私有 Ray Dashboard 提交具名 Job。每次操作均核验 Kubernetes owner UID、四个 Pod、两个物理主机、Ray 和 RIDE Runtime 身份，重算模型权重、tokenizer、引擎包与设备 PCI 标识。当前单模型直接由原生 Ray Serve Job 启动。应用使用单入口、单副本，外部扩缩容关闭。

以下命令的前两步已在第二代集群上执行，原始结果位于 evidence。每个操作 ID 只对应同一个不可变代码包及命令。

```sh
study=production/alternatives/9460/study
generation=ride-9460-private-b41fab4d4cc1
python3.12 "$study/operate.py" bind --expected-run "$generation" --operation initial-native
seal=$(jq -r .result.binding_sha256 "$study/evidence/bind.json")
python3.12 "$study/operate.py" verify --expected-run "$generation" --operation sealed-native-check --expected-binding "$seal"
```

校准需要专属窗口、单一 Ready 模型、已停止的所有 Mod 和四卡独占。操作者先结束其他干扰工作，再执行以下两步。校准沿用 production/serving/protocol.json，0.5 至 128 请求每秒的九档固定速率，每档提交 120 秒，记录独立排空窗口并在第一次不可持续的负载停止。校准未同时观察到一个可持续点与一个过载点时，冻结命令会失败。操作回执提供原始证据在工作区 PVC 上的位置。

```sh
python3.12 "$study/operate.py" calibrate --expected-run "$generation" --operation native-calibration --expected-binding "$seal"
python3.12 "$study/operate.py" freeze --expected-run "$generation" --operation native-freeze --expected-binding "$seal"
```

原生与 RIDE 关闭 Mod 的对照需要两次真实部署和独立所有权证据。现有单副本服务的 `external_scaler_enabled=false` 从 Dashboard 实际读取，不能用于 1/2/4 容量动作。后续维护窗口需退役精确 owner 的应用、启动启用外部缩放且无原生自动伸缩的实验应用，并检查旧应用与推理进程已释放。RIDE 对照需由同一运行中的管理服务通过 SDK 启动，记录实际 Job ID、应用 epoch、单入口和四卡身份，复核引擎配置及绑定后才能与 native 配对。
