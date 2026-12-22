# R12 单副本联动试验

对应 [vllm-hust-engine 实验入口](https://github.com/vLLM-HUST/vllm-hust-engine/tree/codex/r12-joint-qualification-1222/model-profiles/r12/experiments/ride)。控制器与引擎各自保留策略白名单。引擎从已校验的启动参数生成 Program 快照，控制器调用 `select(snapshot, profile)`，再把序列化动作交给引擎 `apply`。引擎复核配置摘要、实例代次和几何。仅在独立副本启动前选择，退出副本后用原始参数和原引导器恢复。

流式请求在排队前计时。首段非空内容到达后调用一次回调，保持租约至上游结束。所有请求共享同一事件循环内的一台副本控制器。固定模式和递增模式都限制 24 路总并发。

```python
from examples.r12_controller import c24

controller = c24(fixed=False)

async def relay(request_id, upstream):
    async with controller.stream(request_id) as (revision, mark):
        first = True
        async for chunk in upstream():
            if first and chunk.content:
                mark()
                first = False
            yield chunk
```

调用方须在客户端中断时关闭异步生成器并取消上游。仅在完整验证过的独立环境中启用。对照运行使用各自全新的控制器。

## 验证范围

从仓库根目录将 src 加入 PYTHONPATH，执行 `python -B -m unittest discover -s tests -p test_streaming.py` 和 `python -B -m unittest discover -s tests -p test_r12_controller.py`。将本仓库根目录及 src 同时加入 PYTHONPATH，运行引擎试验目录中的 `check_controller.py` 复核两个仓库间的动作。

- 已实现 FIFO 准入、按首个有效内容释放预填充额度、缩容排空、过期回调保护和显式策略选择。
- 已执行软件测试和跨仓动作校验。双卡实测使用提交 `6c78b113a000a2267a07f16d4df7a9a40818fe05` 的 SDK 和私有适配器。这里抽取的通用控制器单独接受软件验证。
- 尚未完成同版整包验收、管理服务、Ray、多副本和跨机验证。所有操作均不授权发布。

## 32K 混合批试验

`slice2048` 仅在原 4096 预算、长提示与解码混合且存在超过 2048 的合格预填充时，使用现有 2048 行图的预算。保持原调度器的解码优先、尾块顺序、准入和最低配额。独立进程在启动前核对 RIDE 动作和源码摘要，以 sitecustomize.py 加载引擎适配器。运行时检查 R12_SLICE2048 标记。对照保留全部五窗并核对最慢窗 P99、平均首 token、吞吐及质量。用 `python -B check_slice.py /path/to/prefill_round_robin.py` 做 CPU 回归。仅供实验。

## 48 行 GDN 预处理试验

`gate-rows` 只允许三模型的私有 TP2、MTP2 试验。设备运行前必须核验候选源码摘要，在两卡交替各测 40 对，逐值核对 Q、K、V 和两组门控输出。两卡分别至少 32 对更快且配对中位节省超过原中位的 3% 才试跑 48 行配置。引擎仅改未映射的 48 行解码网格，其他形状、布局和精度回到原实现。RIDE 启动动作不能替代以上检查。服务启动后查验两卡激活标记和端到端判分，不能由单算子加速推算模型收益。

## C24 流式准入补测

调用 RIDE 的 `fill_c24()` 构造单副本控制器。初始允许四条预填充，每多一条开始解码，预填充上限增加一条，最多十二条。总并发上限为 24，缩容等待已有租约完成。以首段非空内容作为解码开始的标志，排队前开始计时。固定四租户与原生引擎配置，分别检查两卡利用率、排空后吞吐、绝对首 token 和失败数。此入口仅供试验，不更改 `c24()` 的默认值。

## 64 列递推和流式计数复核

`value64` 由 RIDE 选择，仅在核对引擎源码、候选摘要及双卡筛选回执后用于私有 48 行试验。用引擎的 `tile_policy.build_wide` 从固定原包源码生成核，`wide_hook.activate` 在载入模块前绑定。其他形状使用原核。此开关尚未进入默认配置。

在私有 9B 驱动生成启动脚本后，用同一环境运行引擎的 `python -B preflight_nine.py <qualification> <launch_vision.py>`。核对 NINE7_PACKAGE、NINE7_CLEAN、NINE7_PROFILES 和冻结回执，编译展开后的脚本并检查控制器作用域。仍需由原安装器核验归档与运行时文件。

RIDE 仓库的 `python -B examples/r12_flow.py <clock.json> <flow.json>` 检查流量计数。每条请求的时钟和回答摘要来自原索引，服务端未写入逐段 token ID。将流重组成全文，核对原回答，按模型分词器重编码并用字符偏移截取至最后一条请求发出之前。此段含首批启动和补位间隙，不能等同于始终 16 路满载。全文计数差是辅助校验，无法给出分段真实计数的误差上界。正式吞吐继续用服务端完成 token 总数和完整时长。详见[测量回执](r12_round8.md)。
