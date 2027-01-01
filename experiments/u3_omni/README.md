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

### 单行图像去噪时的 Q/K 归一化

在 Ascend 上，实验插件为已识别的 DDUMM 028 模型安装实例级 Q/K 归一化。
P0 路径的 512²、8 步、CFG 4、零温单行前向可以使用 NPU RMSNorm。
只融合均方根归一化，先按 BF16 舍入归一化结果，再乘原学习权重。
直接把学习权重并入同一算子可能改变舍入次序，进而改变图像码的置信度排序。

安装发生在独立模型加载后、服务接收请求前。所有 36 层的 Q/K 模块须符合预期；
非标准权重、未知模块钩子或缺少算子时保留原路径。仅修改该模型实例的前向方法，
原模块、参数以及 DDUMM 的图像细节捕获钩子仍在。作用范围限于当前单行前向，
异常退出也会清除。多行组、其他配方及完整请求生成使用原归一化。
上游版本变化时请先复核模块类型和计算公式，并重新核对逐步网格。

每个成功使用该路径的单行分支都会在 U3_BATCH 中记录 q_norm 和 k_norm 各 36 次。
8 步各执行正负分支，单图应各命中 576 次。核对时同时检查逐题 RGB 与网格，
不能从日志出现算子名推断质量相同。回退时恢复此提交前的插件并重新加载模型。

### 单请求保真 KV 与 Q/K、CFG 组合实验（#893）

`tests/kv_replay.py` 只适用于独占的单进程实验。它临时替换单请求预测函数，并在该模型实例上安装 #38 的 Q/K 包装器，退出进程后释放。请勿导入在线服务或共享模型。默认插件、批处理与 SDK 不变。

沿用上面的 DDUMM、权重和 NPU 环境，在本目录运行。将 `PROMPTS` 指向 #893 的 80 条有序 JSONL（每行含 prompt）。使用普通 Python，保留断言。

```bash
PYTHONPATH="tests:.:$PYTHONPATH" python - <<'PY'
import json, os
from kv_replay import replay
with open(os.environ["PROMPTS"]) as prompts:
    replay([json.loads(line)["prompt"] for line in prompts])
PY
```

每臂预热一次（i = -1），之后按题交替顺序。只比较 U3 step 2100、512×512、BF16、8 步、CFG 4、seed 42、贪心的单图。每条 U3_REPLAY 包含题号、实验臂、耗时、命中计数、八步网格和 RGB 摘要。计时从请求构造到同步完成，含解码、PNG、Base64，排除权重加载、HTTP 和哈希。两臂共享同一模型，各请求独立持有两个前缀缓存。首步通过 DDUMM 建立缓存，后七步检查缓存长度并重算图像目标。依赖当前 DDUMM 的前向参数和图像词表布局，布局变化时应停止并重新验证。

- kvselect 仅投影待填位置。both 在相同矩阵形状上使用 #38 的 Q/K RMSNorm，保持乘权重前的 BF16 舍入。每图 Q、K 各命中 576 次。
- CFG 按列独立。完整投影后只在连续的 16,384 个图像候选上组合正负分支。全局采样器依赖原词表位置，局部贪心须把索引映射回去，并保留 softmax 置信度供下一步选位。
- 910B2 同卡 80 对复测，2.1782 → 2.0977 秒，平均节省 80.44 ms，按题配对重采样 10,000 次的 95% 区间为 77.76–83.20 ms。640/640 网格和 80/80 RGB 一致。仅验证组合相对保真 KV 的收益。单独 CFG 的 HTTP 收益未确认，不能将本结果外推到并发或其他采样配置。

本次有序 JSONL SHA-256 为 `20e7bb414c28b31112e2d2ea920dde73aae2c19dd1bc78aa56e24ae65aa9e3a5`。

## 同题八条随机轨迹的隔离对照

`tests/rollout_group.py` 只在专用实验进程中使用。它调用研究环境已有的
uniform 采样器和分段器，模型固定为当前 028 权重，组内禁止换权。SDK、
线上应用和默认生成参数不变。该用例需要调用方自行具备兼容的采样环境。
在已配置模型和插件的实验目录中可按以下方式调用。

```python
from runpy import run_path

compare_group = run_path("tests/rollout_group.py")["compare_group"]

# 由调用方传入采样环境的类和函数，避免给 SDK 增加训练依赖。
records = compare_group(
    prompt, range(2026, 2034), adapter_type, backend_type, build_specs, guidance,
    batches=(1,), num_steps=32, budget=8,
)
```

- `adapter_type` 提供 uniform 单条和批量采样方法，`backend_type(adapter)`
  提供 `rollout_batch`，负责独立随机种子、揭晓顺序和轨迹记录。
  `build_specs(trace, budget_k=...)` 返回 E11 分段，`guidance` 使用统一 CFG 4。
  固定 512×512、温度 1、记录熵，K=8 是本实验配置。
- 每次调用只接收一条提示词。B1 对照按原生事件接口重算。优化路径复用
  模板和 Q/K 归一化，输出投影按行保留末尾 81,923 列再取图像部分。
  全掩码时先复用同一份引导分数，再由采样器按种子独立抽样。后续各算各的。
  32 步时两次 CFG 前向只在第一步共享，整组调用数由 512 降至 498。
- 显式指定 `batches=(1, 2, 4, 8)` 可诊断主干合批。门控投影的输入形状由
  hook 实测。注意力计算、归一化等可批量执行。每层的注意力 Q/K/V/O 投影
  及前馈的 gate/up/down 投影逐行执行，保留与单行参考相同的矩阵形状。
  `gate_shapes` 记录模块收到的输入，`gate_linear_shapes` 记录实际送入
  原线性层计算的输入。直接改变投影形状可能改变训练概率，不能把模块调用
  次数下降当作矩阵乘次数同比下降。脚本逐臂打印摘要，发现差异后整体失败。
- 计时从准备提示词到解码、分段和设备同步结束，排除预热、模型加载、校验及
  第二步重放。比较每个种子的编码、揭晓顺序、逐步 top-1、logp、熵、分段、
  RGB 和相同第二步画布的引导分数。通过只适用于实测样本，不代表奖励或
  梯度验证通过。该实验没有测量服务、控制器和分布式训练。

### 64 步的采样器约束

64 步、每题 8 条、K16 的对照用 `batches=(1, 8), num_steps=64, budget=16`。
在第二个提示词上，原始批量熵归约导致八条 `step_entropy` 的摘要变化。
图像、采样 logp、分段和第二步分数仍然一致。实验仍会拒绝这组结果。

该辅助脚本不修改调用方的采样器。要重现逐条归约对照，在专用采样环境
中保留原有概率和随机数生成，仅在记录熵时按序列切开，再沿原来的轴归约。
例如 `entropy_fn` 是已有的逐位置熵函数，两项输入形状均为
`[序列数, 本步揭晓位置数, 词表大小]`，以下计算返回每条序列的步熵。

```python
if logp.size(0) == 1:
    step_entropy = entropy_fn(logp, probs).mean(dim=1)
else:
    step_entropy = torch.cat([
        entropy_fn(lp, p).mean(dim=1)
        for lp, p in zip(logp.split(1), probs.split(1), strict=True)
    ])
```

对 1,024 个位置，均匀 32 步每次揭晓 32 个，64 步每次只揭晓 16 个。
对照时同时固定步数和批宽。不能从 32 步的结果推断 64 步也逐值一致。
这个处理仅改变记录的归约形状，不关掉熵校验，也不复用别的种子的采样结果。

### 同题 B8 的逐行直写对照

沿用上面的 `compare_group` 调用和逐条熵归约，设置 `batches=(8,)`、
`num_steps=64`、`budget=16` 和 `direct_order=(False, True, True, False, False, True)`。
另一张卡反转各标志。空元组保留原路径。仅用于冻结权重的隔离实验。

36 层各有 7 个投影。除第一步共享外，每步两支 CFG 各跑一次 B8。每组因此少了 63 × 2 × 36 × 7 = 31,752 次显式拼接。每个投影仍按原形状执行 8 次原生矩阵乘，用 `torch.mm(..., out=...)` 把每行写入一块新输出的不同位置。没有跨请求共享缓冲区。这个计数来自代码路径，不能据此推算设备内部的实际复制次数或带宽。

在 9443 的两张 910B2 上分别做单卡实验，固定 U3 028 step 2100，同题 8 条，512²、BF16、64 步、uniform、CFG 4、温度 1、种子 2026–2033、E11 K16。采样熵沿用逐条归约。每卡先跑一次原生，再换序测三对。H 和 W 分别采用 ABBAAB 和 BAABBA，A 是 #42 的逐行拼接，B 是逐行直写。每行的原生列复用本卡同一次观测。

| 卡与配对 | 原生秒 | A 秒 | B 秒 | 耗时缩短 |
|---|---:|---:|---:|---:|
| H 1 | 130.373 | 95.342 | 91.722 | 3.80% |
| H 2 | 130.373 | 93.120 | 91.570 | 1.66% |
| H 3 | 130.373 | 93.160 | 89.610 | 3.81% |
| W 1 | 128.709 | 95.345 | 91.702 | 3.82% |
| W 2 | 128.709 | 95.183 | 89.813 | 5.64% |
| W 3 | 128.709 | 93.239 | 89.799 | 3.69% |

按六对均值计算，**94.231 → 90.703 秒**，缩短 3.74%，固定组大小的吞吐提升 3.89%。相对两次原生均值 129.541 秒为 **1.428×**，距离 2× 还需减少 25.93 秒。

每组从准备提示词计到采样、解码、分段和设备同步，排除加载、预热、验证重放、HTTP、奖励和反向。配对实验 12 组 × 8 条 × 8 项共 768 项与同卡原生和 #42 历史原生记录一致。八项为最终编码、揭晓顺序、逐步 top-1、采样 logp、熵、E11 分段、RGB 和相同第二步画布的引导分数。单题重复衡量计时波动，不能推断其他提示词、权重、训练奖励或梯度。

在 `experiments/u3_omni` 下运行 `PYTHONPATH=.:tests python -m unittest discover -s tests -v` 可验证包装与恢复逻辑。
