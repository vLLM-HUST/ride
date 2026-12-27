# InternLumina U3 与 vLLM-Omni 的单卡交叉实验

本目录独立安装，RIDE 线上双副本和 SDK 不依赖它。目标是测量同一份 DDUMM
step 2100 文生图计算在 Omni 调度下的净变化。第一阶段保留原生生成入口、MoE、
注意力和 KV Cache。第二阶段单独验证文生图在线合批，见文末。

## 对齐上游

- 参考 Lumina dev4 的 Z-Image 预检、单卡 eager 模式和相同请求序列。
  该入口依赖已有的 ZImagePipeline，无法识别 U3 检查点。
- 使用 [Omni 0.23.0rc1 的外部模型注册接口](https://github.com/vllm-project/vllm-omni/blob/v0.23.0rc1/vllm_omni/diffusion/registry.py#L540)，
  通过插件注册 RideU3Pipeline。模型目录仅提供类型信息，实际权重由
  InferenceService028 在加载阶段读取一次。普通模式每次 forward 处理一个完整请求。
- U3 的 generate_interleaved_028 维护有序文本和图片、控制事件及 InsightTok 编码。
  本插件只接受文本生成一张图片。Omni 的标准图片结果不包含 DDUMM 的完整
  助手消息。完整图文模式还需验证事件顺序、终止符、侧文件和后续轮次回放。
  不要用本实验替换现有 /chat 服务。

## 环境与运行

使用同一隔离 Ray 集群的 Head 和 Worker，各分配一张 910B2。两端使用
Python 3.12、兼容的 torch_npu、vLLM-Ascend 0.23.0、vLLM-Omni 0.23.0rc1、
DDUMM 4cedbd2974fd028ca115f055add8b7accb325607 及其第三方依赖。
模型资产和 DDUMM 不随插件分发。预先对照可信 SHA256SUMS 验证所有模型文件。
启动前检查两端包版本和空闲设备，固定当前轮次的输入、环境与输出目录。

每个 Pod 的实验根目录包含以下目录。

- src 为含 third_party/Bard-VL 和 third_party/InsightTok 的 DDUMM 源码。
- weights 包含 checkpoint_step002100.pt、InsightTok/insight_tok.pt 和 Bard-VL-B4-Mask-8B-Instruct。
- env 为准备好的独立环境，home 为专属临时目录，experiment 是本目录的副本。
- 在两个环境中分别执行以下安装，使子进程也能发现插件。先安装已核验的上游依赖。

```bash
cd /dev/shm/u3
env/bin/python -m pip install --no-build-isolation --no-deps --no-index ./experiment
```

在已分配的专属集群中，由 Ray Job 运行以下入口。输出目录的父目录应为两端
共享且可写的专属挂载。输出目录必须尚未创建。这里的参数为当前轮次的实际 Pod IP。

```bash
python /dev/shm/u3/experiment/crossover.py /dev/shm/u3 /workspace/home/u3-results "$HEAD_IP" "$WORKER_IP"
```

## 计时与判据

Head 先原生再 Omni，Worker 顺序相反。两个进程顺序启动，每个磁盘目录只写一次。
每种尺寸各预热一次，随后四条提示词重复三轮。BF16、显式注意力、8 步、seed 42，
关闭选择噪声。计时覆盖调用至取得 PIL 图像，包括 DDUMM 内部图像落盘和读取，
Omni 路径包括调度和 IPC。另存结果、像素校验、预热与初始化不计入热态耗时。
NPU 快照仅用于记录启动前后状态，不是峰值显存。

compare.py 按物理卡对应的 Pod 和分辨率输出 P50、最近秩 P95、串行每分钟图片数，
并重新读取 PNG 校验 RGB 摘要。只在同卡同尺寸的 12 对热态图片全部一致时给出
原生 P50 / Omni P50。大于 1 表示热态中位延迟降低。两张卡结果分别保留，
不把两卡并行耗时与单卡耗时相除。若出现错误或像素差异，保留所有失败证据。

## 第一阶段实测记录

两端的 Python 路径均保留 CANN 的 site-packages
和 tbe，子进程使用镜像自带的 /lib/aarch64-linux-gnu/libjemalloc.so.2。
较早的试跑分别因 tbe 无法导入、退出阶段出现分配器错误而中止。
最终轮 104 张输出校验通过，48 对热态样本像素一致。两卡各自 P50 的均值如下。

| 尺寸 | 原生 | 经 Omni | 延迟变化 |
|---|---:|---:|---:|
| 512 | 2.345 s | 2.523 s | +7.60% |
| 1024 | 7.542 s | 7.600 s | +0.76% |

这是单请求封装实验，未发现提速。两次 Omni 子进程退出都有超时回收警告。
镜像 vLLM-Ascend 0.23.0.post1 声明 Transformers 5.5.4，但 DDUMM 用 4.57.3，
pip check 还报告缺少可选任务涉及的包，依赖校验未通过。不要用于生产部署。

## 第二阶段 · 单卡异步文生图合批

独立实验，无需修改 RIDE、Ray Serve、DDUMM 或 vLLM-Omni。仅支持固定的
U3 纯文本单图配方。这里的在线指长驻 AsyncOmni 接收并发的独立请求，
没有部署 HTTP 服务。普通模式仍用 DDUMM 原始 KV 路径。0.23.0rc1 的普通
diffusion executor 只接单请求。分步模式用原生 StepScheduler 决定准入和
每步的请求集合，Omni runner 管理分行及完成回传。插件通过弱引用查找
各自的前缀，按相同前缀长度分组并执行全序列重算。每个 CFG 分支每组
只调用一次模型。单行独自计算，仍用重算。采样、置信度排序及图像解码
按请求处理。只测了 512 方图、同长前缀、8 步、贪心采样。不能外推至
不同尺寸、混合长短输入或图文聊天。

在前述隔离环境安装当前插件，确保脚本目录与已安装源码一致。
online_job.py 需要每个目标 Ray 节点仅有一张 NPU，ROOT 下有 env、src、
weights、home、experiment，输出目录必须全新。每张卡上串行执行各组。
直接在已配置上述环境的单卡进程内复现主矩阵可用

```bash
python online.py native 1 "$OUT/native1"
python online.py request 1 "$OUT/request1"
for cap in 1 2 4; do
  python online.py step "$cap" "$OUT/step$cap" >"$OUT/worker$cap.log" 2>&1
  grep 'U3_BATCH ' "$OUT/worker$cap.log" >"$OUT/step$cap/trace.log"
done
```

每种模式先预热一张，随后并发 1、2、4、8 各发送 8 个独立请求。
计时包含排队、推理、解码和返回，不含客户端保存及散列。
使用 Ray 时从原始 worker stdout 提取 trace.log，避免重复日志被折叠。
精度诊断另跑同一 native 脚本的独立副本，仅将 InferenceParams028 的
generation_backend 设为 recompute，循环限定 [0, 1]，写到 "$OUT/control"。
可选的 stagger 目录用于错峰诊断，脚本副本限定 [0, 2]，将请求 ID 的 u3
前缀替换为 offset，索引 1 的请求开始前等待 0.85 秒，使用 step 2。


```bash
python online_report.py "$OUT" native1=native1 request1=request1 step1=step1 \
    step2=step2 step4=step4 control=control
```

报告中 exact 对比对应并发的原生输出，exact_step_b1、exact_recompute、
exact_own_c1 均按同提示词与相应单并发结果比较。rows 统计实际模型前向次数，
含两个 CFG 分支。mixed_step_forwards 只统计同一前向内步号不同的情况。
停止实验 Job 即退出，独立实验插件不参与线上路由。

### 实测汇总

[单卡指标](metrics.json) 按模式和并发数记录。以下为 910B2 上的图/分钟。

| 方式 | 1 | 2 | 4 | 8 |
|---|---:|---:|---:|---:|
| DDUMM KV | 25.27 | 25.64 | 25.62 | 25.58 |
| Omni 整请求 | 23.55 | 23.83 | 23.76 | 23.31 |
| Step B1 | 22.23 | 22.37 | 21.63 | 22.48 |
| Step B2 | 23.81 | 31.98 | 32.21 | 32.08 |
| Step B4 | 24.03 | 32.01 | 34.22 | 34.41 |

并发 4 时 B4 的 P50 为 7.01 秒，原生为 9.33 秒。错峰组观察到 50 次不同步号共同前向。
原生和 B1 在同一张卡上，B2、B4 在另一张卡上。每组 8 个请求，并发 8 只有一波。
普通 Omni 与原生 32/32 逐像素一致。分步 B1 对原生重算 8/8 一致，对默认 KV
为 0/8。真正合批的 B2、B4 与分步 B1 也有差异，不能保证固定种子跨批量复现。
本轮不评价画质，未通过生产验收。

## U3 实验分支与 [benchmark #893](https://github.com/vLLM-HUST/llm-workloads-and-benchmarks/issues/893)

上表和 metrics.json 记录的是 [PR #21 的原版](https://github.com/vLLM-HUST/ride/commit/dd8ab1c471a4273883811ef91c9361e7c6a6e5f7)
实验。本分支只变更分步路径。独立回放与服务实验使用同一份 steps.py，
服务另有 Diffusion Resident 适配。本分支未包含该适配，原版 online.py
的 AsyncOmni 入口另做功能验证。请在隔离环境中从当前提交重新构建
并核对已安装 steps.py 的 SHA-256，包版本号沿用原实验版本。

### 对照组 output

固定 512 方图、8 步、CFG 4、贪心采样、无选择噪声、余弦调度和
scheduled_topk。其他配置按原路径执行。每次生成从 1024 个遮蔽位置开始，
每步按计划填入若干位置。剩余数量按请求维护，省去每步读回设备计数。
单行组缓存请求内各 CFG 分支的位置和可见性信息，每步更新图像 token。
注意力仍重算完整序列，只对尚未填入的位置计算词表输出。采样后回填
完整网格再排置信度，保留相同分数时的排序输入。组大小变化时，位置
选择仍以当前请求的掩码为准。此路径要求每次选出的 token 都能解除遮蔽。

符合上述条件的图片直接由 InsightTok 解码成 RGB，省去生成中间 PNG
和重新读盘。计时对比需注明这项差异。回退到原版需重装上面链接的
提交。output 对应 steps.py SHA-256 为
`fe9152fb88efdcdf595ea324ae7f59512ec8172600821f3ef08d3f147108bb0f`。

### 候选 P0

在 output 上扩展到前缀长度相同的 2 至 4 行。只有当步号、遮蔽标记、
剩余位置数都相同且都满足固定配置时，才按每行各自的列号做词表投影。
例如最后一步，两行各有 198 个位置待定。两个 CFG 分支各自只需投影
2 × 198 个位置，原先分别需要 2 × 1024 个。注意力和其他层仍处理
完整输入，端到端提速要看词表投影在总时间中的占比及额外索引开销。

检查 U3_BATCH 的 variant、valid_positions 和 logits_shape 即可核实命中。
步号错开或剩余数不同的组沿用完整投影，单行仍走 output。实验常量
固定为 p0，不支持切换到异步补齐。回退到 output 请重装提交 c9959c9，并核对上方 steps.py 的 SHA-256。
P0 对应 steps.py SHA-256 为
`8353f003fd4c415e2614c1f80b79a10a7a8a217be4efe2fe17861c707c1d507f`。

在 910B2 上，固定同一批次轨迹并按前缀长度映射同一组提示词后，
P0 对 output 的 640 个逐步 token 网格、80 张 RGB 图片全部相同。
这是对重放轨迹的检验。真实在线调度下分组会变化，不能据此保证
任意分组逐像素一致，也不能据此推断 HTTP 吞吐。

### 实际测量范围

在 910B2 上复测了本分支两个提交。以下数字只比较同一个服务栈上的
output 和 P0。原 PR #21 没有 output 的单请求和输出路径优化，不能将
这组差值算作相对 #21 的总收益。

RIDE RTC、Ray Serve 在途上限和 Omni 序列上限均为 4，单卡常驻 U3
step 2100，512×512、BF16、8 步、CFG 4、seed 42。每组 2 次预热，
正式请求为 #893 原序 80 条，失败不重试。突发每 16 秒到达 8 条。
P95 从计划到达算到响应，按时定义为不超过 10 秒。两列以 output / P0
的顺序列出，第二轮调换了部署顺序。满载为 80 条同时入队，客户端并发 4。

| 负载 | 图/分钟 | 到达 P95 秒 | 按时张数 |
| --- | --- | --- | --- |
| 突发 C4 第一轮 | 29.44 / 30.19 | 20.81 / 15.54 | 24 / 40 |
| 突发 C4 第二轮 | 27.99 / 29.19 | 27.81 / 21.56 | 11 / 16 |
| 突发 C4 第三轮 | 28.95 / 29.49 | 22.63 / 18.75 | 23 / 30 |
| 突发 C8 第一轮 | 29.75 / 29.79 | 18.69 / 17.63 | 31 / 34 |
| 突发 C8 第二轮 | 28.95 / 29.30 | 23.40 / 21.28 | 16 / 24 |
| 满载第一轮 | 29.59 / 29.40 | 157.08 / 159.65 | 4 / 4 |
| 满载第二轮 | 29.35 / 29.37 | 160.35 / 157.68 | 4 / 4 |

三轮突发 C4 的吞吐算术平均从 28.79 增至 29.62 图/分钟，按时交付
58/240 增至 86/240。各轮 10 秒内完成图数每分钟的均值从 7.001 升至 10.663。P95 的逐轮平均从 23.75 秒降到 18.62 秒。
两轮满载均值从 29.47 变为 29.38 图/分钟，未观察到持续处理能力提升。
轨迹回放中每个 CFG 分支投影行数由 565816 降到 518482，但回放总耗时
152.30 / 152.26 秒接近。在线批次随时序变化，无法把突发差值全归因于
矩阵乘，也没有证明对其他流量有效。HBM 为设备采样值，最高分别为
29685 / 29689 MiB。

另用本目录 online.py 的 AsyncOmni 原入口运行 step 模式（批上限 4、8 个去噪步骤），两个提交各一张
卡，沿用同一 Omni 退出修复环境。各 1 次预热及并发 1、2、4、8 各 8 次
请求均成功，同请求的 33 对图片哈希全部匹配。此功能检查不计入 HTTP
吞吐。未对原生 DDUMM 做语义质量对照。
