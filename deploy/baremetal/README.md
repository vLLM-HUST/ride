# 在独立 Linux 节点部署 RIDE

在 Head 执行。Head 与每台 Worker 通过 SSH 互通，操作者已核验所有主机公钥。9450 的网站部署继续使用 GenNova-d 的 External HTTP Profile。

## 四机 NVIDIA 集群

[四机配置](four-a6000.json) 让 Head 和三台 Worker 各承担一个 TP1 模型副本，每副本使用 2048 token 上下文和 0.30 显存预算。部署器通过 Ansible 和 rsync 分发同一份软件与模型，在无特权 Bubblewrap 环境运行锁定的 vLLM、Ray 和 RIDE。Supervisor 管理本项目的 Ray 进程，Ray Serve 管理真实模型副本。Instance Controller 通过 Ray Serve 的扩缩容接口提交目标容量。

    bash scripts/one-click.sh baremetal apply cluster.json --known-hosts ~/.ssh/known_hosts --assets /path/to/release-cache

--assets 指定 Head 上的本地缓存。离线部署可携带校验过的 OCI 文件系统、Python wheels 和模型快照。对现场预置的模型目录可指定 --model-asset 0.5B 或 --model-asset 1.5B。普通部署按模型 revision 命名缓存目录。models.py 用仓库 commit、Git blob ID 和 Git LFS SHA-256 校验下载。nvidia-overlay.lock.json 固定 Ray 和 RIDE 插件的部署包。

先运行同一入口的 discover 或 plan 检查驱动、地址和设备。prepare 安装用户态环境，provision 验证多节点 Ray。apply 串联环境准备、建立集群、原生模型、Instance Mod 和并发请求。主机需支持普通 Linux 用户、Python、SSH、rsync、bwrap 和 FUSE，Head 需 Ansible 或发布方的 operator 环境。私网须允许节点间 Ray 通信。

## 运维

status 输出 Ray 节点及 Serve/Controller 实时身份。verify 真正生成文本。logs --component instance 读取 Instance Controller 的 Ray Job 日志。scale --target 2 通过已注册的 Instance Controller 调整容量。rollback 使用上一模型记录。uninstall 针对本次记录的应用、Mod 和 Supervisor 操作。模型、软件缓存和诊断日志保存在用户目录。

运维操作使用同一清单、SSH 配置和部署用户。操作日志在 Head 的 ~/.local/state/ride-images/<集群名>/。服务回执位于配置的 root/state。Dashboard 通过 SSH 本地端口转发访问，集群认证凭据保存在部署账户的私有目录。

## 验收

[四机合同](acceptance-a6000.json) 登记 A–D 的验收标准。驱动库探测、Ray 状态、模型生成和各副本物理归因分别核验。inspect_replicas.py 读取 Serve 副本记录，在对应主机查找真实请求 ID 和 GPU 进程。HTML 报告记录本次实际通过范围。

## 复核本轮实机结果

从本目录运行。复核器读取保存的 Ray 状态、逐请求生成结果、带 request ID 的引擎服务日志和 NVIDIA 进程表。每项缺失或不一致都会以非零状态退出。

    for gate in first repeat add scale fault switch restore; do
      python3 review_evidence.py evidence "$gate" || exit 1
    done

在集群内，推理客户端访问配置清单中 Head 的 Serve 端口。Mac 通过 SSH 本地转发后，可用下面的请求验证当前模型。Dashboard 使用单独的端口 24731。

    curl -fsS http://127.0.0.1:24732/ride-v01-a6000-native/v1/chat/completions \
      -H 'Content-Type: application/json' \
      -d '{"model":"qwen-half","messages":[{"role":"user","content":"What is 2+2?"}],"max_tokens":16}'

[自包含 HTML 报告](report.html) 内嵌实际回执。部署、卸载、扩缩和切换命令的参数保存在 [命令记录](evidence/executed-commands.json)。替换模型会排空并停止上一版本，然后启动新模型。在新模型完成加载之前，统一入口有维护中断。

### 本次验收实例的 Dashboard

本机入口为 [Ray Dashboard](http://127.0.0.1:24731/)。此实例已启用 Ray token 认证。首次打开时，在 Ray 登录框粘贴部署账户的集群 token。以下命令可在部署操作者的 Mac 上把它复制到剪贴板。凭据与集群绑定，切勿写入报告或聊天。

    ssh -o BatchMode=yes -o StrictHostKeyChecking=yes \
      -o 'ProxyCommand=ssh -o BatchMode=yes -o StrictHostKeyChecking=yes -o ProxyCommand=none -W %h:%p campus-via-91-jump' \
      campus-50034 'cat ~/ride/a6000-native/ray.token' | pbcopy

本机端口转发由当前登录会话的 launchd 任务 ai.sage.ride.a6000-dashboard 持有。仅关闭转发可运行 `launchctl remove ai.sage.ride.a6000-dashboard`。集群内的模型服务独立运行。
