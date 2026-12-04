# 9460 专属 Ray 运行环境

目标工作区为 `admin/myc-ride-prod-260`，Kubernetes namespace 为 `coder-workspaces`。平台管理的 Ray 为 2.48.0。四个 Pod 各有一个 NPU。私有运行时使用另一个 GCS、Dashboard、端口、token、临时目录和 Job；外层 Ray 以一个严格分布的 placement group 在每个 Pod 预留八个 CPU 和一个 NPU。首次启动时四个 Pod 位于同一物理主机。定向回收该代际后，操作员在同一 Coder 工作区将四个 Pod 分到两个物理主机，重新核对资源再启动。每次的验证边界以其独立拓扑回执为准。

源环境复用 request-throttling-controller 工作区的 `deploy/raycluster260/template/runtime/`。该目录当时未提交，工作区 HEAD 为 `ff58b96a56e67968fbfd433cda35655d5e7afd2a`。三个实际输入均与 `ray260-vllm023-20261128` 本地发布清单的 SHA256 一致，已逐字节纳入此候选，详见 [来源](sources.json)。其 requirements、兼容插件和惰性启动配置来自以前的 9450 模板。在工作区专用 PVC `/workspace/home/ride-production-260` 上建立启用 system-site-packages 的 venv。本次镜像提供 vLLM 0.23.0+empty、vLLM-Ascend 0.23.0.post1、CANN 和 torch-npu；真实部署前须重核 [head 环境](head-preflight.log)、[镜像和 Pod 清单](pods.json)及 [外层 Ray 资源](platform-ray.json)。离线冻结的 Core 和三个官方 Mods 使用生产 candidate-lock。模型部署只在对应的 LLM actor 中启用 `RAY_SERVE_VLLM023_COMPAT=1`，私有集群的推理请求禁用业务超时。

[启动脚本](start.sh)需要已制备专属 venv 与 artifacts，核对所有包摘要和实际 ingress 补丁摘要，再提交唯一身份的外层 Ray Job。[driver](driver.py)核对 workspace Pod 身份，读取四个实际 IP 并在每个设备安排专属节点。[bind.py](bind.py)通过 Kubernetes 资源 UID、工作区、Pod 就绪状态和 NPU 限额发现当前拓扑。在集群启动时再次将其与 Ray 的四个节点核对。重新创建工作区后须重新核实并审核其新的资源 UID。

在 head 的 `ray-head` 容器内运行：

```bash
base=/workspace/home/ride-production-260
bash "$base/artifacts/start.sh"
"$base/venv/bin/python" "$base/artifacts/status.py"
python3 "$base/artifacts/stop.py" --expected-run "$previously_verified_run"
```

[独立状态](status.py)核对 Ray 版本、匿名 Dashboard 拒绝、认证响应、四节点成员、NPU 和物理设备。定向 [停止命令](stop.py)会先核对精确 Job 和仍在运行的服务与资格任务，只有在专属集群为空时才发出停止请求。它检查外层调度器重新获得四个 NPU。停止服务后，还应核对真实硬件进程和 HBM 占用。此替代环境使用 Ascend，不能替代 A6000 的性能门槛。


在已经核验为同一专属资源拓扑的全新工作区，操作员可从仓库根目录制作并安装以下内容。两个安装步骤均限定为专属 head 容器。

```bash
runtime=production/alternatives/9460/runtime
topology=$(mktemp)
python3.12 "$runtime/bind.py" --require-cross-node > "$topology"
python3.12 "$runtime/stage.py" |
  ssh npc-tohk-209 'kubectl -n coder-workspaces exec -i ray-admin-myc-ride-prod-260-head-vxcw8 -c ray-head -- sh -c "umask 077; mkdir -p /workspace/home/ride-production-260/artifacts; tar -xzf - -C /workspace/home/ride-production-260/artifacts --no-same-owner"'
ssh npc-tohk-209 'kubectl -n coder-workspaces exec -i ray-admin-myc-ride-prod-260-head-vxcw8 -c ray-head -- sh -c "umask 077; cat > /workspace/home/ride-production-260/artifacts/topology.json"' < "$topology"
ssh npc-tohk-209 'kubectl -n coder-workspaces exec ray-admin-myc-ride-prod-260-head-vxcw8 -c ray-head -- bash /workspace/home/ride-production-260/artifacts/prepare.sh'
```

本轮实际回执包括 [私有集群](live.json)、[四节点 SDK 与包读回](worker-versions.json)、[平台四 NPU 预留前](platform-ray.json)和[预留后](platform-after.json)。初次观察程序在导入 Ray 后设置凭据，GCS 拒绝了该探针；修订后的观察程序在导入前设置凭据，重新完成了独立读回。安装时 pip 报告了 vLLM 对 FastAPI、Transformers 的声明版本不匹配，原始安装日志保留在 [installation-mirror.log](installation-mirror.log)。这些版本的功能与性能门槛仍需真实模型分别验收。

首次集成的 LLMServer 通过 DeploymentHandle 实际生成了 8 个输出 token。普通 HTTP 请求在该代际被拒绝。独立的序列化 A/B 复现了问题：同一类经 Ray cloudpickle 送入新 Python 进程后，FastAPI 0.165.1 / Starlette 1.10.0 返回 422，镜像中的 0.123.10 / 0.50.0 返回 200。见 [对照](../serving/fastapi-ab-serialized.log)。新代际启动程序在停服后核实包位置，只卸载私有 venv 中的两个覆盖包，复用已定位的镜像版本。这满足此特定组合的工程兼容需求，Ray 的上游元数据要求 FastAPI 至少 0.133.0，此例外需单独维护。

torch-npu 2.10.0.post4 的 getenv 调试代码会在 `torch_npu.env` 日志打印首次读取的非空环境变量。首次试验观察到 Ray 令牌进入专属模型来源日志。新代际增加此单一日志记录器的启动过滤，并创建新的随机凭据。[真实无害探针对照](guard-before.json)与[加入过滤后的结果](guard-after.json)使用该镜像的原模块，保留其他日志。轮换由操作员在已排空的 workspace 中进行，原令牌的拒绝及新令牌的源日志扫描由 `audit_credentials.py` 单独验收。


跨机重建后的私有 Ray 2.60.0 generation 为 `ride-9460-private-b41fab4d4cc1`。[四 Pod 拓扑](cross-node/topology.json)与[实时成员](cross-node/live.json)分别来自 Kubernetes 和私有 Ray。两台物理节点分别有两个 NPU，四个独立 worker 均读回了镜像 FastAPI 0.123.10。[逐 worker 读回](cross-node/worker-versions.json)。在加载模型前，真实 Dashboard 对原令牌返回 403，对新令牌返回 200；四节点来源日志的预检结果见[轮换审计](cross-node/credential-audit-before-model.json)。

在启动的 head 上，用 `confirm_model.py --expected-run 当前generation` 通过原生 Dashboard 定位实际上线的 Serve Application，核对模型目录并逐模型发出真实 Chat 请求。请求无业务超时。随后用 `audit_credentials.py` 检查新旧令牌能否读同一个 Ray Jobs API，逐节点扫描当前 generation 的真实源日志。工具只返回命中的文件名、读取大小和状态，不导出原日志文字或令牌。
