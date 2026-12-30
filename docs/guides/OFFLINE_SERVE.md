# 专用单机上的离线模型服务

本入口用于已分配给当前用户的独占 Linux 容器。进程在容器内启动自己的 Ray 和 Ray Serve，HTTP 只监听回环地址。没有公网服务、Ray Jobs 提交、策略 Controller 或跨机调度。共享 RayCluster 请使用[原有流程](ONE_CLICK_ACCEPTANCE.md)。

## 使用者

从环境维护者取得受信任的完整离线包，按独立渠道提供的摘要校验，解包到新的本地可写目录。包中含可执行代码，不要使用来历不明的 profile。模型文件和加速卡驱动由平台提供。公开仓库不分发模型、站点插件或依赖包。

在包含 RIDE 脚本的目录运行以下命令。将路径换成解包目录。

```bash
bash scripts/one-click.sh offline-serve /work/experiment
```

前台运行，保持进程存活。首次启动会检查机器架构、Python、端口和 SHA-256，离线安装依赖，启动 Ray 并执行 `ray status`，检查模型服务身份并预热所有副本。看到 `RIDE_OFFLINE` 输出的 `phase` 变为 `serving` 后可在同一容器中使用模型接口。只有端口开放或容器处于 Running 都不足以证明模型可用。

另一个终端可查询状态。第二条命令仅在决定结束日常服务并转入独占测量时使用。

```bash
bash scripts/one-click.sh offline-status /work/experiment
bash scripts/one-click.sh offline-benchmark /work/experiment
```

- 查询在 serving 时核对本机 /v1/models 的应用标识。benchmark_complete 表示已结束，服务已停止。中间阶段和 failed 返回 3，缺少状态文件或身份不符返回非零。
- 常驻时发起测量只提交一次请求，提交成功并不表示测量通过。驱动接续已预热的服务，依次切换到其余配置。也可对全新离线包直接执行 offline-benchmark，此时命令在前台运行到测量结束。
- 原进程退出码为 0 且最终状态为 benchmark_complete 才能判定该 profile 的测量执行完成。检查其报告和逐请求证据后再判断性能和质量。该状态不能替代完整 Controller 验收。
- 要停止常驻服务，向当前驱动发送 SIGTERM，等待退出。无需清理其他 Ray 进程。保留 events.jsonl、state.json、标准输出和应用测量记录，切勿分发 home 内的认证文件。
- 重复启动被锁拒绝时先查原服务。摘要不符、架构不符或端口占用时先核实制品或资源，再从全新目录重试。避免复用失败目录或覆盖旧记录。

## 环境维护者

脚本依赖 Linux、适配的 Python（示例为 3.12，带 venv 和 tarfile 数据过滤器）、足够的共享内存和可用加速卡。预先检查平台版本并构建与目标架构和 Python ABI 一致的完整依赖闭包。包根目录需要以下内容。

| 文件 | 责任 |
| --- | --- |
| profile.json | 固定版本、资源、应用顺序与文件摘要 |
| offline.tar | 普通未压缩 tar，仅含 control/*.whl、engine/*.whl 和可选 wheels.sha256 普通文件，避免加入目录项。控制环境隔离安装并执行 pip check，推理环境继承平台系统包。两者均禁用索引和依赖解析 |
| prepare.sh | 在包根目录运行，确认设备可见数量、驱动与框架版本和只读模型路径。环境变量如需传给服务，在应用模块中设置 |
| application.py | 受信任的模型适配器，负责构建应用、发出真实请求、解析图像、保存结果和校验全部工作负载 |

以下模板用于说明配置格式，需把摘要占位符替换为各文件的实际 SHA-256。额外的适配器和数据文件也应纳入 files。通过受信渠道固定外层包摘要，内部文件表本身无法证明来源。

```json
{
  "machine": "aarch64", "python": [3, 12], "ray_version": "2.60.0",
  "port": 8000, "cpus": 16, "replicas": 8, "timeout": 1400,
  "service": "original", "benchmark": ["original", "optimized", "native"],
  "files": {"offline.tar": "<sha256>", "prepare.sh": "<sha256>", "application.py": "<sha256>"}
}
```

适配器按以下顺序调用，异常将使本次运行失败。

1. stage() 在 Ray 启动后准备只读模型数据。Ray 的 NPU 数来自配置，真实设备须由 prepare.sh 和副本独立核实。
2. build(serve, ip, mode) 返回 Ray Serve 应用。其 /v1/models 应返回 ride.job_id，值为 `ride-{mode}-{驱动进程号}`。仅在直接测量原生实现时可返回 None，由适配器负责进程生命周期。
3. probe(mode) 返回每个副本的一条回执，包含唯一的 replica、status 为 200、ok 为 true 和经解码验证的 RGB 数据的十六进制 rgb_sha256。适配器应对预热设定超时，并记录失败请求的副本、异常和资源状态。
4. measure(mode) 运行固定负载，预热不计入统计。模式切换前释放当前模型和原生子进程。应用应在退出时清理自身创建的子进程。
5. verify_results(modes) 对所有配置执行事先声明的完整性检查。比较固定输入、分辨率、随机种子、采样步数、并发、成功率、成功吞吐和端到端延迟。像素一致性与语义质量分开报告。

For a bounded multi-host allocation with a single request entry, see [offline fleet](OFFLINE_FLEET.md).
