# RIDE 持续服务与维护

此候选面向 Coder 工作区 `admin/myc-ride-v01-four`。服务由独立 Ray Job 持有，在操作员退出后继续运行。工作区的外层 Ray 提供四个固定节点上的 A6000 预留。独占预留内运行 Ray 2.60.0、Ray Serve LLM 和 RIDE，外层 Ray 的依赖和配置沿用平台版本。计算节点运行 Linux x86_64、CPython 3.12、配置中锁定的 vLLM-HUST 发行包。支持矩阵绑定 [profile.json](profile.json) 的具体节点、物理 GPU UUID 和 Ray session。平台重建后需重新核实授权资源、更新经过审核的配置并重新验收。

## 安装、部署与独立读回

从本仓库根目录执行。操作员需有现成的 `campus-50032` 严格 SSH 主机密钥记录、工作区访问权限和可用的 CPython 3.12。预检通过已授权入口读取外层 Ray Dashboard，校验 session 并确认四个设备。预先制备的计算节点镜像、模型路径、模型权限和共享 wheel 缓存均为部署依赖。安装命令创建新的操作员虚拟环境并检查 SDK 和所有官方 Mod。

```bash
export RIDE_PYTHON=python3.12
state="$HOME/.local/state/ride-team-production"
operator="$HOME/.local/share/ride-team-operator-v01"
scripts/one-click.sh production-install "$operator"
scripts/one-click.sh production-identify "$state"
scripts/one-click.sh production-plan "$state"
scripts/one-click.sh production-deploy "$state"
scripts/one-click.sh production-status "$state"
"$operator/bin/python" production/deployment/client.py "$state" qwen-0.5b 'Name a planet.'
```

`identify` 在每个节点独立哈希权重、tokenizer、配置文件。四节点内容一致时才写入 `model-lock.json`。部署时再次哈希并核对。模型锁和服务状态目录由操作员独占。Ready 观察者从另一个 Ray Job 检查服务目录、原生 OpenAI 路由、拒绝匿名写入，并对每个模型真实生成。当前候选的实机安装、Ready、升级、回滚、卸载和最终常驻服务仍待目标平台恢复后验收。

初始 `dual` profile 运行 qwen-0.5b 和 qwen-7b，每个模型一个副本，科研策略默认关闭。模型入口在专属 head 的 `http://127.0.0.1:18671/ride-v01-production/v1`，RIDE 管理入口在 `http://127.0.0.1:18676`，受保护的 Ray Dashboard 在 `http://127.0.0.1:18675`。这些是部署配置中的地址。上面的 client 命令用于提交可公开的验收提示词，Ray 会保存其 Job 命令及结果。实际科研数据应通过授权 head 内的模型 HTTP 连接提交。持续可用性取决于工作区和专属节点存活。这里采用工作区专属兼容环境，平台镜像仍由 Coder 平台负责。

## 升级、切换、回滚和卸载

维护前完成所有 Program、停止新流量并定向停止已注册的运行中 Mods。切换、升级和回滚使用维护窗口，同一组设备先释放旧服务，再启动新服务。没有跨维护窗口保留未完成 Program 的保证。每次获取最新 generation 再提交动作。

```bash
run=$("$RIDE_PYTHON" -c 'import json,sys;print(json.load(open(sys.argv[1]))["current"]["run"])' "$state/state.json")
scripts/one-click.sh production-switch "$state" --shape capacity --expected-run "$run"
# A release upgrade requires a separately reviewed, compatible candidate lock with different wheels.
run=$("$RIDE_PYTHON" -c 'import json,sys;print(json.load(open(sys.argv[1]))["current"]["run"])' "$state/state.json")
scripts/one-click.sh production-upgrade "$state" --candidate-lock "$reviewed_candidate_lock" --shape capacity --expected-run "$run"
run=$("$RIDE_PYTHON" -c 'import json,sys;print(json.load(open(sys.argv[1]))["current"]["run"])' "$state/state.json")
scripts/one-click.sh production-rollback "$state" --expected-run "$run"
run=$("$RIDE_PYTHON" -c 'import json,sys;print(json.load(open(sys.argv[1]))["current"]["run"])' "$state/state.json")
scripts/one-click.sh production-remove "$state" --expected-run "$run"
```

可选 profile 包括原生 Ray 创建单模型的 `native`，RIDE 创建单模型的 `capacity`，以及双模型、具备 KV 专用写权限和独立开发者 wheel 的 `mixed`。四卡单模型容量实验使用前两种 profile。mixed 仅在显式资格测试时使用，第三方 wheel 的 SHA 固定在 release.py；它仅在本次预留对应的临时解释器包目录可见。SDK 定向停止之后，资格入口可在四个仍运行的节点上物理卸载第三方包，并在相同模型 Job 上再次真实生成。软件级的独立卸载证据见 [独立审查](../review/README.md)。

定向卸载核对原有 capsule、run、模型 Job、Serve Application 和预留，维护锁拒绝新写入。单独提交的 CPU 见证 Job 在卸载中持续运行。外层观察者检查三个端口关闭，并分别到四个设备对照部署前后的物理 UUID、活动 GPU 进程和已用显存。不可读取或有占用时资源核销失败。操作员须保留状态目录和原始回执，前后哈希、升级、回滚、故障恢复以其中的 ledger 为准。中断后用 `scripts/one-click.sh production-resume "$state"` 重试已有操作。若替代 generation 已终止且资源已核销，可用 `production-recover "$state" --expected-run "$failed_generation"` 恢复旧 capsule。受控维护会拒绝其他仍在运行的内部 Job。请在完成专属资格工具后再提交维护操作。

## 在专属 head 执行资格工具

`check.py` 只调度当前 capsule 收录并验证过的源码。每次运行使用唯一操作 ID，记录命令、内部 Job ID、输入及输出；重复提交相同操作 ID 和输入会复用回执。不同输入必须使用不同操作 ID。可从绑定的工作区 `shared/production/<generation>` 查看本次原始证据，跨 generation 的数据位于同一私有 `campaign-*/study` 目录。工具运行协议和输入见 [Serving 资格测试](../serving/)。

```bash
"$operator/bin/python" production/deployment/check.py "$state" --expected-run "$run" \
  --operation export-frozen --tool export -- frozen.json --limit 0
"$operator/bin/python" production/deployment/check.py "$state" --expected-run "$run" \
  --operation export-first-page --tool export -- frozen.json --offset 0 --limit 65536
```

第一条命令返回冻结文件的长度与全文件 SHA256。第二条额外提供 base64 数据和下一页偏移。大文件用新的操作 ID 逐页读取，并在归档前自行核对总长度与 SHA256。此接口只导出批准的结果文件。模型密钥、运行时配置和 Mod 写令牌不在导出名单中。资格工具只供受信任的工作区操作员使用；同一 Unix 身份下的代码按受信任扩展处理。

## 复查证据

- [部署/登录实际尝试](evidence/deploy-attempt.log)、[直接和跳板路径](evidence/access-02.json)、[其他路径](evidence/alternate-access.json)记录当前硬件阻塞。
- [干净安装](evidence/clean-install.log)、[管理命令测试](evidence/operator-tests.log)、[真实 CPU Ray Jobs 的无关 Job 保留测试](evidence/cpu-jobs.log)分别记录各自可复核的边界。
- [首次 venv 创建失败](evidence/clean-install-venv-copy-failure.log)记录可重定位 CPython 被复制时无法定位标准库的问题。安装器改用原解释器的符号链接后通过。
- [验收合同](contract.json)和 [总合同](../ACCEPTANCE.yaml)规定发布门槛。候选未取得 GPU 部署回执、P2/P9 仍受阻，暂未创建发布标签。

计算节点的 OCI 镜像 digest 尚待工作区恢复后实读。现有证据覆盖候选 wheel 身份和已记录的历史 vLLM 版本。完整镜像锁、GPU 本轮 Ready 与长期可用性仍属于发布门槛。[真实 CPU Ray Jobs 的完整 capsule 分段提交执行](evidence/cpu-jobs-staging.log)还验证了 80,000 字节载荷经过不可变片段传输后的 SHA256。[真实 Core wheel 的 CPU 切换回执](evidence/cpu-wheel-upgrade.log)记录了各 Job 加载 rc1、rc2、rc1 时的 wheel SHA、SDK 来源校验、定向停止和独立同群 Job 存活。


### 独立插件与取消请求的实机复核

在 mixed generation 上先运行 `--tool developer`，指定 `--output` 为该 generation 的 `results/developer`，`--dashboard-token-file` 为该 generation 的 `qualification-dashboard.token`，`--manager-token-file` 为其 `management.token`。模型身份和网络入口取自当前 Ready 回执。将插件安装、启动和两次定向停止的事件保存在同一目录。将以下命令的 run 绑定到已确认 Ready 的 mixed generation，并确认专用 18709 端口空闲。

```bash
shared=$("$operator/bin/python" -c 'import json; print(json.load(open("production/deployment/profile.json"))["shared"])')
scope="$shared/production/$run"
"$operator/bin/python" production/deployment/check.py "$state" --expected-run "$run" \
  --tool developer --operation independent-developer -- \
  --id "review-$run" --management http://127.0.0.1:18676 --dashboard http://127.0.0.1:18675 \
  --endpoint http://127.0.0.1:18709 --model-service ride-v01-production --model-id qwen-7b \
  --manager-token-file "$scope/management.token" --dashboard-token-file "$scope/qualification-dashboard.token" \
  --output developer
"$operator/bin/python" production/deployment/check.py "$state" --expected-run "$run" \
  --tool retire_addon --operation retire-readiness -- developer --expected-run "$run"
"$operator/bin/python" production/deployment/check.py "$state" --expected-run "$run" \
  --tool cancel_probe --operation p3-cancel -- --output p3-cancel
```

卸载工具先取得当前管理进程的写入隔离，核对两次停止的实际 Job ID 和 Ray 状态，在四节点独立校验第三方 wheel SHA、每个 RECORD 项与安装字节。随后以原子更名撤销独立包目录并逐个删除其文件。其他模块和 Core 位于不同目录。最终从同一 RIDE 管理服务检查 `AdapterNotInstalled`，并对原模型 Job 再生成一条回复。资格回执分别写入 `results/developer/uninstall-readback.json` 和 `results/p3-cancel/events.jsonl`。可在获授权的同一工作区读取这两个明确文件。保留身份绑定和受限结果导出，具体文件不能通过任意路径读接口获取。


可在操作员机器上按名称提取这两份原始记录，选项为 `p3-cancel` 或 `third-party-uninstall`。每页返回原始字节的 base64 和完整文件 SHA256。命令如下。

```bash
"$operator/bin/python" production/deployment/check.py "$state" --expected-run "$run" \
  --tool generation_export --operation read-addon-result -- third-party-uninstall --expected-run "$run"
```
