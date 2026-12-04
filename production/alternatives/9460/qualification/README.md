# 9460 硬件替代验收

本附录只增加 9460 Ascend 硬件路径。P1–P9 逐项映射、不可修改的原始合同与基准配置的 SHA256 见 [amendment.json](amendment.json)。原 9455 结果保留各自产生的平台、引擎、资源与候选身份。9460 的软件栈、设备型号、模型文件及业务行为均须独立取证。发布范围不能由一轮硬件探测得出。

## 现场读回

四个已分配 Pod 均在物理主机 host-192-168-0-5，其可见的独立 Ascend 910B2 卡编号为 0、6、5、4。卡编号以节点内为作用域。四个 Pod 的实际 PCI BDF、Pod UID、节点名、设备映射及所执行的只读命令分别保存在 [physical-1](physical-1)。这些证据允许注明同机四卡，当前布局无法验收跨物理节点的 P3。平台模板的外层 Ray 老版本和私有候选运行时应独立采集真实版本。已观察的外层平台为 Ray 2.48.0，镜像中的 vLLM 为 0.23.0+empty，vllm-ascend 为 0.23.0.post1。[平台状态](../runtime/platform-ray.json) · [镜像实际读回](../serving/head-inventory.txt)

## 正式入口与冻结协议

在产生发布套件可验证的 owned generation 后，沿用原 serving/binding、measure、audit 命令。选择 9460 时将 RIDE_HARDWARE_PROFILE 显式设为 `9460-ascend`。原 A6000 默认不需要此变量。使用干净活动生成的 scope 和全新 campaign。首次保存的四 Pod 读回已经是历史证据，每次新建或替换工作区都须重新读回，不要复用本目录样本。将本次 capture_9460.py 取得的脱敏 npu-pods.json 放在独占 scope 内。相同硬件、模型、分词器、候选 SHA、工作负载、身份、控制模式必须在各个 arm 一致。不能为获得更高收益临时改变模型上下文、dtype、并行、seed 或速率。

```sh
python production/alternatives/9460/qualification/capture_9460.py "$NEW_OBSERVATION"
cp "$NEW_OBSERVATION/npu-pods.json" "$RIDE_RUN_DIR/npu-pods.json"
export RIDE_HARDWARE_PROFILE=9460-ascend
python production/serving/binding.py create "$CAMPAIGN"
python production/serving/measure.py calibrate "$CAMPAIGN" --deployment 'LLMServer:qwen-0.5b' --model qwen-0.5b --tokenizer "$MODEL_PATH" --ray-address "$GCS"
python production/serving/measure.py freeze "$CAMPAIGN"
python production/serving/measure.py run "$CAMPAIGN" --key "$FROZEN_ARM" --manifest-sha256 "$FROZEN_SHA" --deployment 'LLMServer:qwen-0.5b' --model qwen-0.5b --tokenizer "$MODEL_PATH" --ray-address "$GCS"
python production/serving/audit.py "$CAMPAIGN" "$FROZEN_SHA"
```

以上命令依赖原服务套件生成该运行的 ready.json、head.json、models.json、Runtime、身份文件和端口，且需原有每个 arm 的准备和 access_records 收集步骤。request arm 使用实际 Mod endpoint。单独启动一次 9460 模型试验不能产生这些文件或取代整套链路。四设备盘点和软件回归已经执行；本附录没有发起正式模型压测、扩缩、故障注入或生产部署。

## 观测与成本

每个 Ray worker 使用节点亲和的只读任务读取 npu-smi、ACL SoC、可见 davinci 设备、Pod IP 与名称，再与 Kubernetes 实际节点、限额、Pod UID 交叉核对；四个芯片按 host+PCI BDF 唯一识别。核验器只支持每个 worker 一整块设备，同一 Pod 只能导出一个明确 BDF。多个可见设备、逻辑切分或无法交叉核对时，当前实现拒绝绑定。单物理主机可保留完整的同机测量，聚合判定要求 2、4 副本饱和点的已完成请求真实分布在两个或更多物理主机。

正式采样使用 Ray 2.60.0 的 NPU 原生资源名，原代码按相邻样本的时间差累积 (total − available) × seconds。报告单位为 npu_seconds。每一档同时保留真实请求、Ready 身份、路由日志、原始资源序列和独立的 npu-attestation.json。功耗、AICore、HBM 是设备读数；推理 cost 以预约设备秒计。不能把 1 个 NPU 秒直接当作 A6000 秒来作跨硬件性价比比较。独立观察命令 npu_observer.py 的 discover、watch、cost 分别取得局部设备信息、保留 Ray 预约时间序列、按同一公式重算预约设备秒，另给按工作负载窗口截断的值。负载结束标志是运维控制。业务请求保持 -1 / None 不设超时。

```sh
python production/alternatives/9460/qualification/npu_observer.py discover --pods "$RIDE_RUN_DIR/npu-pods.json" --pod-uid "$POD_UID" --pod-ip "$POD_IP" --card "$PHYSICAL_CARD" --chip 0 --output "$NEW_DEVICE_DIR"
python production/alternatives/9460/qualification/npu_observer.py watch --gcs "$GCS" --node "$NODE_A" --node "$NODE_B" --node "$NODE_C" --node "$NODE_D" --stop "$OWNED_STOP_FILE" --output "$SAMPLE_FILE"
python production/alternatives/9460/qualification/npu_observer.py cost --samples "$SAMPLE_FILE" --run "$ARM_FOLDER/run.json" --output "$NEW_COST_JSON"
```

独立 watch 在 sidecar 中跨越统计窗口时，选择严格覆盖该窗口且额外时间最小的原始片段，保留原件与裁剪依据。相邻样本超过 8 秒、其他工作负载占用预留资源、GCS 或设备身份变化均不能据以通过。四卡物理分配不等同于四副本 Ready 或跨机分流。后者需 Serve 状态和可按 request ID 对齐的真实副本日志。

## 未完成的门槛

原 9455 mixed fixture 及 hooks 仍有固定 GPU 口径和 9455 tokenizer 默认路径。未完成移植和实机复核前，不能在此依据其返回值认定 P5 或完整 P4。设备能力、进程释放、引擎 abort、KV 作用、SDK 实机、完整升级回滚以及最终服务端到端均需在实际运行中逐项判定。原生容量曲线、无 Mod 开销及策略收益都需要 9460 上相同硬件的独立 calibration 和三个交错重复。协议原有 5% 框架门槛、容量提升 1.3×/2×、比例、SLO、全量失败分母及 3600 秒长稳均保留。[软件回归](runner-regression.log) · [已安装 Ray 管理器源码校验](ray-software-path.json)

物理设备信息的取证依据为驱动提供的 npu-smi 命令，Ray 资源的有无从当前集群独立读回。[Huawei 驱动命令](https://www.hiascend.com/doc_center/source/en/CANNCommunityEdition/910/softwareinst/instg/instg_0064.html)
