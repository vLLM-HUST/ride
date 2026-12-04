# 9460 私有 Ray 管理面

该入口将仓库正式 RIDE Runtime 和生产鉴权 HTTP handler 作为 head 上的长期 Ray Job 启动。第三方 runtime-observer 由公开 SDK 注册为第二个 Ray Job，只读 capabilities。它通过 HTTP GET 报告管理面的实际协议、状态和观察时间。它没有申请 NPU、部署模型、提交控制策略或修改伸缩配置的接口。正常模型推理和扩缩容仍由 Ray Serve 所有。

## 部署与检查

操作员从本仓库根目录运行，私有 generation 取自对目标工作区验证过的 active.json。每条命令都拒绝错误 generation。必须使用目标 head 的授权网关。脚本把冻结代码及观察插件 wheel 安装到自己的不可变 capsule 目录，管理进程导入原隔离 venv 中已锁定的 Core 和官方插件。启动前逐个验证 wheel SHA、包版本及所安装的 Python 与 entry point 文件。端口 18676 和 18677 位于 head 回环地址。

```sh
ctl=production/alternatives/9460/control/operate.py
python3 "$ctl" start --expected-run "$PRIVATE_GENERATION"
python3 "$ctl" status --expected-run "$PRIVATE_GENERATION"
python3 "$ctl" stop --expected-run "$PRIVATE_GENERATION"
```

start 对同一活动 generation 幂等。stop 核对 owner 记录、管理 Job 命令、Runtime 身份以及观察器 Job ID，先停止观察器，再停止管理 Job。若 Runtime 还有其他登记的资源，则要求其所有者先处理。退休的 generation 保留所有记录，不会通过同一不可变 Job ID 重用旧状态。新的 private generation 使用新的身份、状态和管理凭据。

管理面 URL 为 head 内 http://127.0.0.1:18676。管理密钥位于 `/workspace/home/ride-production-260/control-state/<private-generation>/<management-job>/management.token`，仅由同一工作区被授权的操作员使用。SDK 读取可通过 RideClient.status()；写操作由生产鉴权保护。观察器没有这份凭据。Runtime 仅列出自己登记的模型；Dashboard 上独立部署的 Serve Application 单独列出。写入操作或采用外部模型需要显式管理流程。

## 已观察到的结果

第一次在父平台注入 RAY_ADDRESS 的环境中启动时，SDK 的实际目标偏向外层 2.48.0，管理和观察器两个 Job 都进入了错误 Dashboard。两个 Job 均已由本次操作定向停止。随后清除 SDK 地址覆盖，验证 JobSubmissionClient.get_address()、实际 GCS 和直接 HTTP /api/version，再在 /api/jobs/<id> 对两套 Dashboard 分别读回结果。[首次直接读回](evidence/placement-first.json) · [外层两个 Job 的退役回执](evidence/misplaced-stop.json)

在私有 generation ride-9460-private-f8d1164420b0 中，独立 HTTP 观察者读到两个目标 Job 在 2.60.0 均为 RUNNING，2.48.0 均返回 404。重复启动复用同一 Runtime 和两个 Job，匿名管理写得到 403。Runtime 自有模型列表为空；这组数据只验收管理面和只读观察器运行路径。之后为专属集群维护定向停止两个私有 Job，均返回 STOPPED。[正式启动](evidence/private-start.json) · [双 Dashboard 原始记录](evidence/placement-private.json) · [独立核查](evidence/audited-private.json) · [维护停止](evidence/private-maintenance-stop.json)

在仓库根目录独立重算当前已归档记录。

```sh
python3 production/alternatives/9460/control/audit_readbacks.py production/alternatives/9460/control/evidence
```
