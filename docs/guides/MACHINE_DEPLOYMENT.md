# 从指定机器部署完整 RIDE 服务

状态：2026-11-06，固定提交的双 devbox、双 TP1 功能链已完成 9 次真实生成，
含请求等待/恢复、管理接管和停止隔离。冷启动使用 30ec6a4，管理重启入口使用
3a4adde；随后合入上游 0.3.3 安全修复的开发版通过 103 项软件检查，尚未重新
执行 NPU 验收。Linux 软件 CI 的 103 项、CLI/构建及轻量 SDK 检查也通过；验证清单已按组织规范迁存 benchmark，原件哈希保留。短证据见[验证清单](https://github.com/vLLM-HUST/vllm-hust-benchmark/blob/427c452767d6f7a820da96f4de70dcca786198d8/reports/ride-control-plane-20261106/source/evidence/machine-deployment-20261106/summary.json)。
当前合并候选包含 0.3.4 公共对象和外部模型插件，118 项本地软件测试及 CLI/构建检查通过；该组合未重新执行 NPU 验收。
入口自身的 PASS 只表示部署就绪检查通过，不证明真实推理、Controller 动作或性能收益。
本功能在 RIDE 实现；gennova-d 后续消费，不复制部署器。

## 裸机一键启动 Ray、Serve 和 vLLM-HUST

0.3.4+serve.1 候选。使用 [机器清单](../../examples/serve-cluster.json) 和 [部署计划](../../examples/serve-deployment.json)。
从 Head 运行，机器不需要安装 Kubernetes。部署过程为 Ray 官方 local launcher → Ray 集群成员与资源校验 → RIDE 管理 Job → Serve 应用 Job → 模型副本 → 可选 Controller。安装基础 SDK 不会安装 Ray 或 vLLM。

### 首次准备

1. 仅使用明确分配的专用 Linux 节点和可信隔离网。核对机器身份、主机密钥、空闲设备和端口。操作用户能从 Head 无交互 SSH 到自身和每台 Worker，预置专用登录身份、known_hosts、rsync、pgrep、Python 和 venv。Ray launcher 自身关闭严格 SSH 主机校验，入口会先按 known_hosts 检查全部节点，仍须保证网络可信。不要在清单中提供私钥。不要让不可信用户访问 Dashboard、管理端口或未提供应用认证的推理入口。
2. 在专用账号各节点安全预置相同的 Ray 令牌文件 `~/.ray/auth_token`，权限 0600。使用 `RAY_AUTH_MODE=token`。管理 API 绑定 Head 回环地址。控制节点需有匹配的 Ray 2.60.0 和 RIDE。示例用 `file_mounts` 分发 Head 的 `/opt/ride-release` 离线 wheel 目录，含本版 wheel、serve extra 所有依赖及校验清单 SHA256SUMS。确保架构和 Python ABI 匹配。运行前审查所有 setup 和 start 命令，它们会以 SSH 用户身份执行。
3. 设备节点的基础 Python 环境需能导入已验证的 vLLM-HUST 和匹配的设备后端。用固定 Git 提交的 VCS 安装或干净源码树，填入 `vllm_commit`。示例提交仅用于展示，需核实本次后端兼容性。不得同时装两个提供 vllm 的发行包。预置驱动、运行库、权重及节点可见设备。每个副本只使用一个节点，TP 等于该副本请求的整卡数。需要安装自有环境时用 Ray 的 `worker_setup_commands`，不要把设备依赖加入 SDK。
4. 两个文件放在一起，按实际 IP、端口、用户、模型名、路径及资源修改。部署名称与 cluster_name 一致，Head 自定义资源为 `<名称>-head`，值 1。示例的两个模型合计最多使用 3 张 NPU。只有一张卡时保留第一个模型、固定一个副本，机器清单只列实际节点。GPU 配置使用 `ray_actor_options.num_gpus` 并移除 NPU。外层 Job 只负责应用生命周期，不占模型卡。

### 启动与检查

```bash
python3 -m pip install '.[serve]'
export RAY_AUTH_MODE=token
bash scripts/one-click.sh machines-validate examples/serve-deployment.json .ride/lab
bash scripts/one-click.sh machines-up examples/serve-deployment.json .ride/lab
bash scripts/one-click.sh machines-status examples/serve-deployment.json .ride/lab
curl -fsS http://10.0.0.10:8000/v1/models
curl -fsS http://10.0.0.10:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"small","messages":[{"role":"user","content":"2+2?"}],"max_tokens":16,"stream":true}'
```

安装 wheel 后也可执行 `python -m ride.deployment up PLAN DIRECTORY`。校验只读本地文件，部署按计划摘要记账，重复 up 使用原目录。先确认节点 IP、Head 标记、单副本资源及卡数上限，随后检查 Serve 应用名、部署状态、副本数和模型目录。资源检查不保证所有副本能同时放置。就绪不证明实际推理成功。分别请求每个模型，验证输出、流式结束、请求取消、未知模型拒绝和实际设备进程。验收时遵循下方实机流程。

每个应用独占根路由。Serve ingress 按请求体的 model 精确选择对应 Deployment，模型副本通过私有 Unix socket 运行 vLLM-HUST。支持 `/v1/models`、`/v1/chat/completions`、`/v1/completions` 和 `/health`。每个模型的 router 默认 p2c，可选 round-robin。num_replicas 和 autoscaling_config 二选一，由 Serve 独占副本伸缩。该路径不依赖 Ray Serve LLM，不提供前缀或 KV 感知路由。

仅 `bootstrap` 加 `dedicated: true` 时可设置 `start_proxy: true`。已有 Ray 需预先提供空闲的 Serve Proxy，并设置 `start_proxy: false`。停止时执行 `bash scripts/one-click.sh machines-stop examples/serve-deployment.json .ride/lab`。它先停依赖服务，核对模型 Job 终态及同名应用删除，再请求停止管理 Job。保留 Ray、Proxy、模型和平台资源。若 Job 被强杀，残留应用会阻断停止确认，须先核对应用归属与日志，禁止全局 shutdown。新计划使用新目录，先处理原计划的未知结果。

### InternLumina-U2 文本和文生图

[目录原版 Ascend MOD](https://vllm-hust.sage.org.ai/plugins.html#internlumina-u2) 的执行入口是独立的 `vllm-hust-u2`。RIDE 复用 Extension Manager 校验启用状态和兼容性。每个任务在一张 NPU 上启动一次原版进程，模型加载和建图时间计入请求。Ray Serve 负责部署副本和路由，管理 API 和 SDK 均不导入模型。此路径与 R11 OpenAI 文本适配器分开。

使用 [U2 计划](../../examples/serve-lumina.json) 替换上例的部署计划。共用同一份 Ray 机器清单，实际只有一个 Worker 时将 worker_ips 改为该机器地址。只需 U2 时不安装 vLLM。需要混部时将 U2 模型条目追加到 vLLM 计划的 serve.models 数组，保留 vllm_commit 和原首模型别名，保证副本有不同的设备配额。

每个可调度 U2 的节点预置独立的 Python 3.12 环境和 CANN/OPP 9.1.1。按目录原版安装 0.1.1 MOD、Extension Manager 0.3.1.dev1（b544e54）、torch 2.10.0、torch-npu 2.10.0.post4、Triton-Ascend 3.2.2 与 MOD 自身 requirements。保持与 Ray 环境分离，确保 Worker 启动时已加载 CANN 运行库。准备独立的上游源码和管理器配置，首次安装时执行以下步骤。已 prepare 的目录不可再次应用补丁。

```bash
source /opt/lumina/venv/bin/activate
# 仅在 U2 环境安装。PyArrow 27 导入时要求 NumPy 2，与原版 MOD 的 NumPy 1.26.4 冲突。
python -m pip install 'pyarrow==20.0.0'
python -I -m pip check
python -I -c 'import datasets, numpy, pyarrow; print(datasets.__version__, numpy.__version__, pyarrow.__version__)'
export U2_SOURCE=/opt/lumina/InternLumina-U2
export VLLM_HUST_EXT_CONFIG=/opt/lumina/manager.json
git clone --branch ascend-npu-support https://github.com/InternLM/InternLumina-U2.git "$U2_SOURCE"
git -C "$U2_SOURCE" checkout --detach 7fa4d2c24831824f23a91745600de7fd8601434d
vllm-hust-u2-prepare "$U2_SOURCE"
vllm-hust-ext extension validate org.gennova.internlumina-u2
vllm-hust-ext extension check org.gennova.internlumina-u2
```

确认输出同时含 compatible 和 configured 后，仅在该配置中启用此 MOD。

```bash
vllm-hust-ext extension enable org.gennova.internlumina-u2
vllm-hust-ext extension plan org.gennova.internlumina-u2
deactivate
```

模型目录使用 [ascend 权重](https://huggingface.co/internlm/InternLumina-U2/tree/8e3d57f3cb190323334752952a622bb5b97086c1/ascend)，含 7 份 safetensors、索引、配置、tokenizer。仅文本任务可从计划移除 atoken。文生图另需 [AToken-So/D 与许可](https://github.com/apple/ml-atoken/blob/main/MODEL-LICENSE)，按许可用于科研，权重不随 RIDE 分发。两类权重合计约 35 GiB，另留运行时和缓存空间。

在有写入权限的独立准备目录中核对可信来源后，冻结每个资产的 SHA-256。示例假设准备目录是 `/data/model/InternLumina-U2`，其中 `ascend/` 保存模型文件，`atoken-sod.pt` 保存在同级。若 Worker 上已挂载只读目录，在挂载前的制品准备端生成清单，不要修改 Worker 的挂载权限。纯文本计划移除 atoken 后，清单也不含 AToken。

部署计划的 `weights_manifest_sha256` 是清单文件本身的 SHA-256。示例中的 64 个零仅供演示格式，必须替换。先按实际机器修改示例的副本及相邻的 Ray 机器清单。以下命令只在准备端执行一次，将摘要写入单独的部署文件。

```bash
python3.12 - <<'PY'
import hashlib, json
from pathlib import Path
plan = json.loads(Path('examples/serve-lumina.json').read_text())
model = plan['model_services'][0]['serve']['models'][0]
root, mod = Path(model['model']), model['mod']
paths = {p.name: p for p in root.glob('*.safetensors')}
for name in ('model.safetensors.index.json', 'config.json', 'tokenizer.json', 'tokenizer_config.json', 'special_tokens_map.json'):
    paths[name] = root / name
if 'atoken' in mod:
    paths['atoken-sod.pt'] = Path(mod['atoken'])
digests = {}
for name, path in paths.items():
    with path.open('rb') as stream:
        digests[name] = hashlib.file_digest(stream, 'sha256').hexdigest()
raw = json.dumps(digests, sort_keys=True).encode('utf-8')
with open(mod['weights_manifest'], 'xb') as stream:
    stream.write(raw)
mod['weights_manifest_sha256'] = hashlib.sha256(raw).hexdigest()
with open('examples/lumina-frozen.json', 'x') as stream:
    json.dump(plan, stream, indent=2)
PY
```

将归档的模型、AToken 和 `weights.json` 预先分发到每台可调度 U2 的 Worker（含可调度的 Head），以只读方式挂载到计划中的相同绝对路径。只允许受信的准备端修改资产。Ray 的 wheel 分发不会搬运这些文件。保留清单的原始字节，不要在节点启动时重新生成或格式化。每个副本启动时会按计划核对清单摘要，再顺序读取所有权重校验摘要，请为大模型预留时间。健康检查和每次请求前对比文件系统标识、inode、大小、修改和状态变更时间。需要更新资产时重新冻结并部署，不能就地替换。

将冻结的计划和相邻机器清单放在 Head 的 `examples/` 下，在 Head 的 RIDE 环境运行以下命令。使用全新部署目录，已有应用时先按记录停止原应用，不要在同一集群同时执行两份独占根路由的计划。

```bash
export RAY_AUTH_MODE=token
bash scripts/one-click.sh machines-validate examples/lumina-frozen.json .ride/lumina
bash scripts/one-click.sh machines-up examples/lumina-frozen.json .ride/lumina
curl -fsS http://10.0.0.10:8000/v1/tasks -H 'Content-Type: application/json' \
  -d '{"model":"lumina","task":"text","prompt":"What is the capital of France?"}'
curl -fsS http://10.0.0.10:8000/v1/tasks -H 'Content-Type: application/json' \
  -d '{"model":"lumina","task":"t2i","prompt":"A red ceramic cup on a wooden table"}' \
  | python3 -c 'import base64,json,sys; open("cup.png","xb").write(base64.b64decode(json.load(sys.stdin)["b64_json"],validate=True))'
```

请求只接受 model、task、prompt 三项。文本结果在 text，图片结果在 b64_json。固定文本上限 64 token，图片为 512×512。任务失败后核查对应 Ray Serve 副本日志。验收需分别验证文本、图片内容、取消和资源释放，不能用已发现 MOD 或配置校验替代。

## 用户入口与责任

安装仓库主干的 `ride-control-plane[ray]` 后，在可访问目标机器及服务地址的操作环境执行：

```bash
bash scripts/one-click.sh machines-validate deployment.json .ride/deployment
bash scripts/one-click.sh machines-up deployment.json .ride/deployment
bash scripts/one-click.sh machines-status deployment.json .ride/deployment
```

等价的已安装入口是 `python -m ride.deployment validate|up|status|stop PLAN DIRECTORY`。
validate 仅检查配置，无 SSH、安装或远端 Job。up 串行执行：
Ray 官方集群启动器（可选）→ 托管 RIDE 管理 Job → 模型启动/就绪 → 独立 Controller
启动/就绪。操作命令退出后，服务仍是独立 Ray Jobs。

部署前用户或平台提供已授权的机器、设备权限、互通网络、持久目录及模型权重。
bootstrap 的 Ray launcher setup_commands 可以安装明确版本依赖；本入口不安装
宿主驱动、不下载猜测的权重、不更改 Coder 模板或使用宿主 Docker socket。
在 Coder 里先核实 owner、工作区 ID、Pod/设备与实际机器身份；名字不是归属证据。

## 配置契约

以下为结构示例，地址、资源、类型和路径必须按实际环境填写，不能直接作为实机计划：

```json
{
  "schema": "ride.deployment/v1",
  "name": "myc-ride-devbox",
  "ray": {"mode": "existing", "address": "http://10.0.0.10:8265"},
  "management": {
    "endpoint": "http://10.0.0.10:19100", "listen": "0.0.0.0:19100",
    "state_file": "/workspace/home/myc-ride-devbox/state.json",
    "resources": {"node:10.0.0.10": 0.001}, "runtime_env": {}
  },
  "model_services": [{
    "id": "model-a", "type": "vllm", "model": "/models/example",
    "endpoint": "http://10.0.0.11:8000", "port": 8000,
    "num_cpus": 2, "num_gpus": 0,
    "resources": {"NPU": 1, "node:10.0.0.11": 0.001},
    "args": ["--tensor-parallel-size", "1"], "runtime_env": {}
  }],
  "controllers": [{
    "id": "throttle-a", "type": "request-throttling-managed",
    "model_service": "model-a", "backend": "http://10.0.0.11:8000",
    "endpoint": "http://10.0.0.10:9000", "port": 9000,
    "configuration": "/persistent/throttle-a.json",
    "configuration_sha256": "REPLACE_WITH_FROZEN_SHA256",
    "resources": {"node:10.0.0.10": 0.001}, "num_gpus": 0
  }],
  "readiness_timeout_seconds": 600
}
```

Controller 的 configuration 内容及 peer token 以独立请求包的当前契约为准；
文件必须分发到管理和执行节点，且 ID、endpoint 和 SHA 相符。Controller 的
runtime_env 必须注入凭据，操作环境也需设置同一 token 变量；不把凭据放在命令行。
各节点安装固定 RIDE/Controller/引擎版本，或在相应 runtime_env 配置固定依赖。
管理 Job 的 working_dir 由入口上传冻结配置；模型和 Controller 使用各自 runtime_env。
管理 Job 必须固定节点，state_file 的父目录在该节点上预先存在且可持久写入。
readiness_timeout_seconds 控制 Ray launcher 和各运维就绪阶段的期限；管理 API 探测也有有限期限，均不是推理业务 timeout。管理服务不可达时，status 仍返回持久操作记录和 UNKNOWN 观测，不把缺测显示成健康。

对于新版独立请求包，使用其 `request-throttling-managed` 类型，并在 spec 指定
`configuration`（所有执行节点及管理节点上相同的绝对路径）和
`configuration_sha256`。按请求包的 `ride.controller/v1` 配置声明允许的模型池。
固定副本部署还需声明模型池激活，例如 plan 顶层增加：

```json
{"model_bindings": [{"controller": "throttle-a", "model_services": ["model-a"],
                      "token_env": "RIDE_CONTROLLER_TOKEN"}]}
```

入口先检查操作环境的 token 变量存在，再启动服务；全部服务就绪后，通过公开
`/control/capabilities` 协商预声明模型池能力，并调用 `/control/activate`。
只激活本次已启动、Ready 且 Job ID 精确匹配的模型，核对 activated/replica/job_id
回执；UNKNOWN 不自动重放。token 值不写进命令行；Controller 环境需使用同一凭据。
这只连接用户明确指定的固定模型池，不实现调度算法或扩缩决策。
固定副本模式的模型由部署器拥有；不能再启动另一个实例 Controller 接管同一批模型。

bootstrap 模式将 ray 改为：

```json
{"mode": "bootstrap", "address": "http://10.0.0.10:8265",
 "cluster_config": "/absolute/path/cluster.json"}
```

cluster.json 使用 Ray 官方 local provider 配置（JSON 同时是合法 YAML）；明确
cluster_name（等于部署 name）、provider.head_ip、provider.worker_ips、auth、
file_mounts、setup_commands 和 Ray 启动命令。配置及依赖需固定，不从浮动 main 安装。
入口调用 `ray up -y --no-restart /absolute/path/cluster.json`，记录配置 SHA。
仅用于本次专用、已确认无冲突的机器；--no-restart 不是多租户归属门禁。

复用官方启动器：[Ray on-premise deployment](https://docs.ray.io/en/latest/cluster/vms/user-guides/launching-clusters/on-premises.html)。
Coder 的 SSH 代理、rsync、节点内部地址及工作区间连通性必须实际验证，不能因
Coder terminal 可用就推断官方 launcher 可用。不适配时先修本入口，不用手工启动冒充一键成功。

Ray 的最小安装可以启动节点，但不保证 Jobs API / Dashboard 存在。setup 必须
安装固定版本的 `ray[default]`，例如本轮镜像使用 `ray[default]==2.48.0`，
并验证 `ray.dashboard.modules.job.job_head` 可导入。head 启动显式启用
Dashboard，传入 `--autoscaling-config=/absolute/path/ray_bootstrap_config.yaml`，
否则不能据 head 启动推断 worker 已准备好。系统包在 venv 可导入不代表 venv/bin
内有对应 console script；可用该解释器运行实际已验证的
`python -m ray.scripts.scripts start ...`。入口还会只读等待 Jobs API，
不能把这个等待理解为重新提交 Job。

## 准备固定源码包

运行全套 Linux 检查时不能只拷贝 tests：现有测试还依赖 scripts 和验收配置。
使用完整提交导出，避免遗漏或混入未提交文件：

```bash
python scripts/prepare_machine_source.py /path/to/ride REVIEWED_COMMIT /new/payload
```

输出 repository/（完整已提交源码）和 source-manifest.json（提交及逐文件 SHA）。
从该提交构建 wheel，将 wheel 和固定 Controller 依赖加入包，通过 Ray 的
file_mounts 分发；在 setup_commands 安装，head_setup_commands 运行
`python -m unittest discover -s /remote/payload/repository/tests`。
软件前置失败应阻止 Ray/模型晋级，保留完整失败；不删失败项来让检查通过。

## 身份、重复执行和失败

操作目录保存 SQLite Journal、管理配置和 readiness.json。配置与集群文件 SHA
固定；同目录换配置拒绝。每次远端动作前持久记录 intent；完成动作重用回执。
启动结果未知时保留 UNKNOWN，下一次拒绝盲重试。应检查原 Job、操作接口和日志，
当前版本尚未提供自动确认 UNKNOWN 的恢复命令，不能删 Journal 来重投。
模型就绪失败可重新执行同配置 up，仅继续检查已有 Job，不重复启动。
模型与 Controller 由公开 SDK 条件启动；已有同名的其他 Job 不被静默接管。
管理地址的 workspace/name、管理 Job entrypoint/metadata 和服务 Job ID 均核验。
就绪失败不自动全量回滚，保留日志和已有服务，以免破坏仍在执行的工作。

显式停止（会中止运行中的请求，不等于排空）：

```bash
bash scripts/one-click.sh machines-stop deployment.json .ride/deployment
```

仅按记录依次停止 Controller、模型、管理 Job；不运行 ray down/ray stop，
不删除 devbox/卷/共享权重。正常在线缩容仍应使用实例 Controller 的请求/KV 排空契约。
停止后需核终态；停止中的部署不允许 up 自动重建。重新部署需新 name、操作目录
及专用管理 state_file，不把另一个部署的状态文件拿来覆盖。管理状态和部署 Journal 均保留。

管理进程的受控重启（模型和 Controller 继续运行）：

```bash
bash scripts/one-click.sh machines-restart deployment.json .ride/deployment --operation-id restart-1
```

必须使用明确 operation ID，重试沿用同一个 ID。先持久保存原管理状态和服务 Job
身份，准确停止原管理 Job，等待终态，再以同一持久 state_file 创建新的管理 Job。
核对新进程、原 run_id 及模型/Controller Job 身份后才完成接管。停止或提交未知时
保留 UNKNOWN，其他 up/stop 不得绕过未完成的重启；不实现自动故障转移或高可用。
首次受控重启要求原管理 API 可读；已离线且没有快照的故障恢复尚未实现。

## 分阶段验收

1. 软件：顺序、配置冲突、就绪阻断、重复部署、未知提交、准确停止和安装入口。
2. 单 devbox：真实 Ray 管理/模型/Controller Job，命令退出后继续服务。
3. 双 devbox：两个 TP1 模型，地址与设备身份正确，真实请求和限流动作。
4. 异常/接管：重复 up、部分启动失败、管理进程重启接管、停止隔离、归档/回收。
5. 后续：单模型跨机器 TP/PP 与性能分别验收，不由双 TP1 推出。

首轮固定两个已分配 devbox、至多两张 NPU；具体平台、工作区、物理设备、源码、
镜像、模型和运维收尾时间须在真实执行前冻结。无有效身份/网络/设备证据不提交模型。

## 本轮结果及尚未验收的范围

- 固定版本冷启动：官方 launcher 创建两个 Ray 节点，随后独立管理 Job、两个
  TP1 vLLM Job、请求 Controller Job 就绪并激活模型池。启动命令退出后服务继续运行。
- 真实业务：9 次非流式生成，3 个两轮 program，第二轮带回上一轮真实输出。
  等待/恢复使用公开 drain/activate 门控，不是容量限流收益或算法对照。
- 管理进程 PID 15628→23186，run_id、模型/Controller Job 及 program 后端保持；
  重复相同重启和 up 没有新建服务；停止请求 Controller 后模型直连仍可用。
- 7 个 Job 已终止；原件与停止日志按 SHA 下载验证后，两个临时工作区及其
  Pod/Deployment/Service/PVC/PV 均删除，2 张 NPU 申请释放，物理卡进程已核实。
- r2 漏验收脚本、r3 缺 venv Ray console、r4 最小 Ray 无 Jobs API 的失败均保留。
  原运行的自动 Job ID 不改写；开发版现在默认用实例 ID 作为 Job 名前缀。
- 当前两个 devbox 位于同一物理宿主；跨物理主机、单模型跨机器 TP/PP、流式请求、
  长稳、故障自动恢复、界面入口和性能收益未在此轮验收。原管理 API 已离线且无
  快照的恢复、UNKNOWN 自动核销仍不支持。
- 后续 0.3.3 集成新增状态单写者/持久化修复、Job 名前缀和地址回执，仅软件验证；
  不把旧固定提交的硬件证据外推为这组最新代码已经完成同样的真机验收。
