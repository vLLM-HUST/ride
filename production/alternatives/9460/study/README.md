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

## 维护窗口内切换实际模型所有者

`operate_shape.py plan` 已分别在实际 Ray 头节点执行，两种模式的引擎配置完全相同。原生模式以独立 Ray Job 调用发行包的 `deployment/native.py`。RIDE 模式以独立模型服务 ID 调用已安装 SDK 的 `models.start`。操作中的 `--operation` 标识一个实例，从 plan 到 stop 保持一致。下一次重建同一形态使用新标识。

```bash
common=(--expected-run ride-9460-private-b41fab4d4cc1 --expected-runtime e4664888790141459fd12126b13c8a55 --expected-binding "$seal")
source_scope=(--calibration-scope prod-05deaaab55d38ebe)
python3.12 "$study/operate_shape.py" plan --mode native --operation first "${common[@]}" "${source_scope[@]}"
python3.12 "$study/operate_shape.py" plan --mode capacity --operation first "${common[@]}" "${source_scope[@]}"
```

维护时先按原应用 owner 和 epoch 定向退出其服务。随后对所选模式使用相同参数依次调用 `start` 和 `status`。后者核实 Ray Job、独立应用 epoch、模型目录和实际清单，并返回新的 `scope`。切换前对旧模式调用 `stop`，要求 Ray Job 终态、已无模型应用、四张 NPU 均可分配。启动前及停止后均使用独立 Ray 强制节点亲和任务，核对 kube Pod UID、host/PCI 与驱动进程表，每个设备上的进程均已释放才返回成功。用同一入口的 `devices` 查看四卡当前 PID、显存和原始 npu-smi 输出。

若原校准单例已退役，已验证的实验 native 形态可在同一绑定上运行固定校准。通过 `operate_formal.py calibrate --scope <native-scope>` 和 `freeze` 传入 common 参数，freeze 的真实 Job 回执返回正式实验清单的 SHA256。使用 `operate_formal.py next` 附加 common 和 `--manifest-sha256 <sha>` 读取下一条。将形态切换至该项需要的所有者后执行 `operate_formal.py window --scope <scope> --key <key>`，同样带上 common 和清单校验值。每条正式测量都沿用通用 capacity_arm、measure、access_records，包括准备、读回、分流取证与 Mod 回收。全 324 个窗口按冻结顺序结束以后执行 `audit`。部分执行或失败时保留原始目录供审查。重连同一代码包和参数会重用原具名 Ray Job。

可通过 `export_evidence.py binding.json ./local-binding.json --expected-run "$generation" --expected-binding "$seal"` 拉回原始绑定文件。相同命令可拉回允许清单内的请求 JSONL、资源采样、原始副本快照和冻结清单。分页时核验路径、长度与 SHA256，目标文件必须尚不存在。实际导出的原始文件和字节校验回执见 evidence/source-binding.json、evidence/export-receipt.json。

## 无人值守的串行执行

`operate_matrix.py submit` 在工作区私有 Ray 头节点提交长期存活的具名协调 Job。它等待绑定同一 generation、Runtime、卡和校准包的显式 `handoff`。等待期间没有模型启停和压测。收到交还后依次独占四卡，启动 native 单副本、跑固定校准至首次过载、冻结清单、按完整 324 个窗口的原顺序切换模型与 Mod、从真实副本拉取访问日志、执行独立审计，最后按物理进程表核销。这一流程不会覆盖失败的原始输入或结果。

```bash
python3.12 "$study/operate_matrix.py" submit "${common[@]}" "${source_scope[@]}"
python3.12 "$study/operate_matrix.py" status "${common[@]}" "${source_scope[@]}"
# 仅在前一负责人已经交还专属窗口时执行
python3.12 "$study/operate_matrix.py" handoff "${common[@]}" "${source_scope[@]}"
```

同一版本重连返回已有 Job 和 checkpoint。若进程异常终止，先审查持久化的失败阶段和已有窗口，保留原始请求及未完成样本，用新的 `--attempt <标识>` 提交恢复后的候选。另一个协调器仍在运行时拒绝接管。子阶段及完整清单位于 PVC 的 `p6-study/<generation>/orchestration/checkpoint.json`、`study/frozen.json`、`9460-formal.json`。重建后的 Ray 集群需要重新核实硬件、模型以及 Runtime 绑定，再交还给新 generation。

正式窗口结束后，运行 `collect_matrix.py <本地新的tar.gz路径> --expected-run <私有代际> --expected-binding <绑定SHA> --manifest-sha256 <冻结SHA>` 回收允许清单内的原始文件。该操作要求协调器已结束或进入已记录的失败状态，按流式压缩从 workspace PVC 读出，各文件哈希在接收端重新计算。源端不生成临时归档。

正式比较的 native、ride-off 和 no-op 对外使用同一个地址 `http://127.0.0.1:18671/ride-v01-9460-p6/v1`。Request Mod 的同一前置限流入口为 18701，后端仍是此路径。每次重建使用新的 Ray Job ID 和 Serve Application epoch，路径保持不变。重新使用 RIDE 模型 ID 前，还要独立读回先前 Job 为终态、属于同一 Runtime、其卸载时的四张物理卡已无进程。
