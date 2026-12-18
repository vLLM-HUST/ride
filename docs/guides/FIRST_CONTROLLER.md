# 从 SDK 到两个可运行的 RIDE 控制器

一次请求从哪里进，谁决定发往哪个后端，停掉一个控制器后另一个还能工作吗？用两个独立插件和两个 CPU 模型替身就能观察这些行为。

```mermaid
flowchart TB
    R["RIDE 管理进程 · 配置、身份、生命周期"]
    R -. 启停与探测 .-> L["Demo · 并发上限与排队"]
    R -. 启停与探测 .-> T["Template · 选择一个后端"]
    C["客户端"] -->|POST /v1/chat/completions| L
    L -->|放行| T
    T -->|第 1、3、5 次| A["CPU 替身 A"]
    T -->|第 2、4 次| B["CPU 替身 B"]
```

## 先跑起来

先按[主仓 README](../../README.md#跑通第一条请求)运行。主仓通过[依赖清单](../../examples/controller-requirements.txt)安装配套插件。可以在开发环境中核对实际加载的 SDK 和插件。

```bash
python - <<'PYTHON'
from importlib.metadata import entry_points, version
import ride.sdk as sdk
print(version("ride-control-plane"), sdk.__file__, sdk.PROTOCOL_VERSION)
for plugin in entry_points(group="ride.controllers"):
    print(plugin.name, plugin.value)
PYTHON
```

应能找到 `course-starter` 和 `demo`。SDK 源码位于 [src/ride/sdk](../../src/ride/sdk/)，插件注册表由各包的 pyproject.toml 提供。

[完整示例](../../examples/controller_walkthrough.py) 启动私有的 local 管理进程，分配回环端口并写入临时配置。它使用已安装的插件。修改源码后重新安装相应包，或在安装时给每个开发目录加 `-e`。

观察 `#1` 到 `#4` 的两个地址交替出现。两个替身独立计数，所以回执依次为 `mock-1, mock-1, mock-2, mock-2`。随后只停止 limiter，检查 router 仍 Ready，恢复 limiter 并确认 Job 身份发生变化。第五次回到 A，收到 `mock-3`。脚本退出时停止自建进程并删除临时目录。

## 修改源码并跑回归

在主仓根目录、刚才的虚拟环境中执行。下列命令在同级新建两个源码目录；如果已有克隆，保留自己的改动，直接用对应路径安装。可编辑安装会替换当前虚拟环境中的示例插件。

```bash
git clone https://github.com/vLLM-HUST/ride-controller-template.git ../ride-controller-template
git clone https://github.com/vLLM-HUST/ride-controller-demo.git ../ride-controller-demo
git -C ../ride-controller-template switch -c my-routing 431d1acc16c1b59a581d87269305990e1eb32441
git -C ../ride-controller-demo switch -c my-limiter f4656914af5221f567b6cde0ffd3a5c915066ec1
python -m pip install -e ../ride-controller-template -e ../ride-controller-demo
RIDE_MANAGED_SMOKE=1 python -m unittest discover -s ../ride-controller-template/tests -v
python -m unittest discover -s ../ride-controller-demo/tests -v
python examples/controller_walkthrough.py
```

修改路由时打开 `ride-controller-template/src/course_ride_controller/policy.py`。研究排队时看 `ride-controller-demo/tests/test_demo.py`，测试会暂停第一个请求，等第二个请求进入等待队列后再放行。串行调用本身不会触发排队。

## 写自己的策略

1. 在 `pyproject.toml` 中用 `ride.controllers` 注册类型。类型指向继承 `PythonControllerAdapter` 的类。一个类型可以启动多个有独立 ID 的实例。
2. **Observe** 读取候选地址和已派发次数。模板只看配置，若新增负载或健康观测，要定义来源、有效期和无候选时的行为。
3. **Decide** 在 `policy.py` 用游标选目标，锁内只保留选择与计数。**Actuate** 在锁外通过 `PeerClient` 发出一次请求。若后端不可达，本次失败，下次请求才轮到下一个目标。
4. **Verify** 对照控制器的 `/status` 和后端回执。尝试将策略改为固定选 A，先预测四条回执再运行测试。派发计数包含失败，模型返回值的正确性另测。

向 KV 管理扩展时可从快照和动作结果的版本检查开始。向副本管理扩展时，用 RideClient 查模型 Job 身份，并在排空后有条件地停机。两者的接口边界见 [SDK](SDK.md)，本例只验证请求管理。

<a id="ray"></a>
## 从本地迁到已有 Ray 集群

本地模板只绑定回环地址。跨节点用 Demo 的冻结配置路径，先准备可达的真实后端。管理端与执行节点安装同一版 RIDE 和 Demo，配置目录在两端按相同绝对路径挂载。执行节点要能绑定所选 IP，管理端能访问该地址。请使用隔离内网，服务无认证。

在 Devbox 设置已有集群的 `RAY_ADDRESS`（Dashboard 地址）、独立的持久化 `RIDE_STATE` 路径和工作区标识 `WORKSPACE`。管理环境需安装 RIDE 的 ray extra，Ray 版本与集群一致。

```bash
ride start --ray-address "$RAY_ADDRESS" --state-file "$RIDE_STATE" --workspace "$WORKSPACE"
```

在同一环境的第二个终端，设置 `SHARED_DIR`、`CONTROLLER_IP`、`BACKEND`（仅 HTTP 源地址）和 `MODEL`，使用空闲的 9012 端口。以下命令假设 Ray 暴露了对应的 node 资源。先核实节点资源名与 IP。为避免覆盖现有实例，使用全新的配置目录和实例名。

```bash
RUN_DIR="$(mktemp -d "${SHARED_DIR:?}/ride-XXXXXXXX")" || exit 1
export RUN_DIR
export NAME="$(basename "$RUN_DIR")"
export ENDPOINT="http://${CONTROLLER_IP:?}:9012"
export BACKEND="${BACKEND:?}"
python - <<'PY'
from pathlib import Path
import hashlib, json, os
from urllib.parse import urlsplit
e = os.environ
root = Path(e["RUN_DIR"]).resolve()
config = dict(schema="ride.controller/v1", id=e["NAME"], role="demo",
              endpoint=e["ENDPOINT"], backend=e["BACKEND"], max_concurrency=1,
              state_file=str(root / "demo.db"))
path = root / "controller.json"
path.write_text(json.dumps(config))
spec = dict(endpoint=config["endpoint"], configuration=str(path),
            configuration_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
            resources={"node:" + urlsplit(config["endpoint"]).hostname: 0.001})
(root / "instance.json").write_text(json.dumps(spec))
PY
ride start controller demo --name "$NAME" --config "$RUN_DIR/instance.json"
ride describe controller "$NAME"
ride logs controller "$NAME"
```

确认 Ready 并核对 `/identity` 的 ID、角色和摘要后再发请求。检查模型返回的内容和计数变化。

```bash
curl -fsS "$ENDPOINT/identity"
curl -fsS "$ENDPOINT/v1/chat/completions" -H 'Content-Type: application/json' \
  -d "{\"model\":\"${MODEL:?}\",\"messages\":[{\"role\":\"user\",\"content\":\"Hello\"}]}"
curl -fsS "$ENDPOINT/status"
ride stop controller "$NAME"
```

在 Ray Dashboard 的 Jobs 中按 RIDE 返回的 Job ID 查启动日志。Demo 以独立进程运行，不会自动生成同名 Actor。只有显式创建 Ray Actor 的实现才会出现在 Actors 中。手动 `ray job submit` 的作业也不会自动归 RIDE 管理。

如果找不到插件，检查当前解释器的 `ride.controllers` 入口并重启自己的管理进程。摘要不匹配时核对两端文件内容和路径。Job 已运行但探测失败时检查执行节点、监听端口与网络。完整部署及验收另见[安装说明](INSTALL_AND_DEPLOY.md)和[验收规程](../reference/ACCEPTANCE_PROCEDURE.md)。


## 维护这条路径

更新插件时，先在插件仓库通过本地测试，再将候选提交的完整 SHA 同步到依赖清单、源码示例和主仓 README。用全新虚拟环境复跑 README。[软件 CI](../../.github/workflows/sdk-software.yml) 对每个主仓 PR 安装固定版本的两个插件并验证请求路径、单独停止和恢复。回归失败时保留原有预期，先对照 SDK 协议、配置和实例日志。
