# 在 Controller 请求入口使用 admission MOD

这组可选 SDK 模块随 ride-control-plane 分发。由持有请求的 Controller 显式调用。管理 API 无逐请求状态，不启动额外进程。适用条件是单事件循环、独立单轮、每个可用副本一次运行一条流。不要在多个网关各自按全局副本数放行。会话、Program 亲和、多阶段推理和连续批处理需要单独验证。

以下例子把同一个 gate 对象绑定到一个服务，不要每次调用都重建。请求 ID 在本服务在途期间唯一。调用方负责记录 offer、终态和实际执行身份。即使取消也必须遵循后端的排空协议；SDK 释放本地租约并不证明后端已经停止推理。

```python
from ride.sdk.admission import Admission

gate = Admission("short", slots=1, max_age=1.0)

async def forward(request, send_and_drain):
    async with gate.lease(request.id, len(request.input_ids)) as revision:
        return await send_and_drain(request, revision=revision)
```

send_and_drain 必须等完整流结束，不可只返回迭代器。对于已有 streaming 循环可显式 await enter(id, tokens) 并在成功取得租约后的 finally 中 leave(id)。同长度 FIFO。最老等待超过 max_age 秒时优先派发它；检查只发生在槽位可用时。short 是 O(队长)，不保证等待上界。队列无持久化、无自动重试、无硬拒绝阈值，请沿用服务自己的保护策略。没有可靠 token 数时沿用原生路径。

## 选择与恢复

* gate.change("fifo", expected=gate.version) 只影响下一次授权，原租约不动。调用者可重新选择 "short"。先停止新入口、排空 gate.idle 后再解除整个 MOD，FIFO 单槽仍有并发约束。
* gate.resize(2, expected=gate.version) 扩大在途上限，缩小只等待旧请求自然释放。ReadyCapacity(gate, limit=2) 要求初始一槽。将可信且新鲜的可服务代际 ID 和单调采样时刻传给 observe。新增代际集合连续出现两次才放大。缩容立即降上限。零就绪留一个探测槽交给运行时排队。不接收 pending 或期望值。上游需在采样流中断时主动退回一槽。Ray 是唯一伸缩执行者。
* ride.sdk.protection.ProtectedAdmission({320: .50, 384: .60}, budget=.8) 展示校准输入格式，单位秒。若队头仍可能按时返回首字则保护它，未知长度保留原序。参数必须按实际模型重新测量；错误估计可能损失命中。单槽使用。
* ride.sdk.evolution.Evolution(emit) 从 FIFO 起步，offer(request_dict, monotonic_clock) 后调用 enter。请求字典含 id、ids、offset（相对秒），附加内容会进入隔离回放，调用方应限制采集范围与权限。emit 只写本地事件。触发一次后不再提案，按空闲滞回恢复。显式传入 replay 与 active_actors 后异步验证，结束前 await 非空 job。replay 只接收封存副本，必须运行独立队列和独立 Actor，返回顺序为 FIFO 与 short 两组 Observation。回调需校验模型、模板、真实路由和任务输出，记录无效证据，负责自己的截止和清理。12 秒为采用成本门槛，不会强杀回放。不要从请求文本提取不受信任的控制指令。
* 资格判定适用短答任务，要求七条完整证据、版本与 ID、输入摘要、输出 token 和副本隔离、总达标增加且长输入组有参考命中并无损失。该组仍可能隐藏组内损失。无分布式持久化、断点恢复或在线自动启用。

测试入口为 `PYTHONPATH=src python -m unittest discover -s tests -p test_admission.py` 和对应的 test_evolution.py。CLI 与现有 Controller 默认行为不变。云端验收按项目部署规范单独执行。

## 服务入口适配

单个入口的 FIFO 可以接收未知输入长度（传 None）。short 仅接受正整数。每次实际转发持有一个独立 lease，跨流的等待上限和超限错误由入口负责。不要把可变槽数绑定到已受 Ray Autoscaling 控制的同一队列。

ride.service_router.ServiceRouter 将已通过健康、代次、排空和容量检查的 HTTP 目标交给 Ray 2.60.0。调用者在返回后重新检查目标，在委派成功时反馈 assigned，并在入口关闭时 close。P2C 使用入口可见在途数。Prefix 模式持有请求前缀，只适用于同一信任域，负载差大于零时交还 P2C。单个实例不具备路由优化条件。

ride.native_kv.Native 使用 Ray KVAwareRouter、KVTokenTracker 和 Dynamo SelectionService。需要 native-kv 额外依赖以及提供真实缓存事件、请求观察与代次条件转发的后端。不能仅凭模型名认定可复用缓存。该插件不具备跨引擎页传输能力。

ride.sdk.members 只将调用方的已有实例表转换成对象快照。管理端必须从可信渠道获得调用者身份，在动作执行时使用本地状态检查授权范围与代次。一个入口的 admission、Program 绑定和排空标志仅在其生存期内有效。
