# 独立 Controller 的 RIDE SDK

这是0.3.2开发分支的最小公共SDK，协议版本1。当前软件、云端和NPU验证范围见[跨项目路线图](../architecture/CONTROLLER_ROADMAP.md)，不由SDK版本自动授予。

```python
from ride.sdk import RideClient

ride = RideClient("http://ride-management:19100")
result = ride.models.start(
    "myc-model-a", model_spec,
    operation_id="persist-before-call-unique-operation",
    expected_job_id=None,  # 明确要求当前没有这个模型Job
)
model = ride.models.describe("myc-model-a")
# 自动停止前由对应Controller完成请求和KV双排空。
ride.models.stop("myc-model-a", expected_job_id=result["job_id"])
```

导入SDK不启动服务，不加载Ray、vLLM、Torch或FastAPI。客户端不自动重试，默认HTTP无限等待；管理探测可显式设置单独timeout。SDK不会自动创建工作区/集群，也不会替调用方做策略决策。

## API与安全条件

- `GET /api/v1/capabilities`：不触发模型/Job健康查询的纯能力端点；返回protocol_version及条件启停能力。
- `POST .../model-services/{id}/start`：新请求体为`{spec,operation_id,expected_job_id}`。SDK先核版本/能力；服务端在单管理实例锁内比较原Job身份后再提交。
- 同操作ID/同载荷返回原Job；同ID异载荷409；已提交但结果未知409，不重投。`GET /api/v1/operations/{operation_id}`查询原Job及状态，响应不泄露原模型spec。
- 模型spec可声明带时区的`start_not_after`绝对截止，要求管理端`start_deadline=true`。截止后不创建新Job；已完成操作仍可查询、重放原结果，不延长资源窗口。
- 停止仅接受准确expected_job_id；错误身份拒绝。旧平面start/stop API保留兼容，新包不使用无条件停止。残缺新请求体拒绝，不能降级到旧API。
- `ride.controllers` entry point继续提供command/probe。`PythonControllerAdapter`复用冻结配置SHA、进程命令和身份探测；具体Controller只声明module和role，业务循环归自己。
- `Journal`提供独立SQLite操作记录；实例不能共享同一状态文件。它不构成多管理副本一致性或任意外部动作的exactly-once保证。

SDK也提供PeerClient、ControllerAdapter协议、load_configuration及Controller端点查询。调用其他Controller只通过管理端发现的端点与公开API，不import对方策略。

## 兼容与限制

本分支从071976e隔离开发，已整合必要既有部署修复并通过有限真实功能验收；原工作树其他未提交研究改动不覆盖。RIDE管理服务为单实例单写者，原子比较只覆盖同一个Runtime，不宣称跨多个管理进程的分布式CAS或高可用。控制器可对只读观测失败重新读取，但不能因此重投未知动作。

测试：`PYTHONPATH=src python -m unittest discover -s tests -v`，再build并在干净环境安装wheel，核`import ride.sdk`、CLI与独立插件发现。测试内Ray/model执行为fixture；真实验收另按标准入口执行。

## Ray Serve LLM 发布候选中的 Controller Mod

通过 Python 包的 `ride.controllers` entry point 注册独立 Adapter。Runtime 发现该包后调用 `command(spec)` 提交 Ray Job，调用 `probe(spec)` 查询当前运行身份。Job 可以直接运行 HTTP 服务，也可以持有一个具名 Actor。Actor 的 namespace、名称和目标 Application/Deployment 组成适配器绑定。停止 Mod 采用 Runtime 返回的准确 Job ID，模型由独立 Job 管理。[第三方示例包](../../examples/queue-budget-mod/pyproject.toml)及其[真实控制动作记录](../../acceptance/runs/v01-four-9455/g2-r1/effects.jsonl)。

容量动作的调用从 Serve Dashboard 获取当前对象；成功的 SDK 回执包含操作身份、对象 UID、执行前后版本。操作方随后查询 Dashboard 核对 Ready 与实际副本。KV 采用同样的动作契约，执行方使用单副本引擎 API，并从引擎指标核对缓存效果。下面的 `actor` 是已由 Runtime 启动的 Instance Mod 在同一 Ray 集群中的具名 Actor。

```python
from ride.sdk import make_action
import ray

snapshot = ray.get(actor.observe.remote())
action = make_action(
    snapshot, "set_capacity", {"target": 2},
    operation_id="scale-for-next-wave", actor_id=authorized_writer,
)
receipt = ray.get(actor.apply.remote(action, credential))
```

同一操作 ID 绑定同一载荷，重放会返回原回执。外部效果若因进程退出而无法判断，调用方须按目标对象的独立读回来调和 UNKNOWN。该协议依赖受信的工作区和单管理实例。三个官方 Mod 的 package、执行入口、端口和可运行部署命令见[发布清单与验收](../../acceptance/framework-v01/README.md)。
