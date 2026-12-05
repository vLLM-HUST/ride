# 9460 持续服务与发布回归

本入口针对团队专属的四 NPU Ray 2.60 集群，在维护窗口内升级 RIDE 管理程序并回滚，维护期间模型入口有停机时间。启动的模型为 Qwen2.5-0.5B 与 7B，通过相同 OpenAI 入口提供服务，三个策略 Mod 全部关闭。发布工具复用两个特定 Git 提交的管理 capsule、SDK 和模型配置。基线与候选的实际管理程序、插件包清单不同，Core 版本均为 0.3.5rc2。两者每个输入的 SHA-256 均在 [artifacts.json](artifacts.json)。

## 运行

先按[私有运行时文档](../runtime/README.md)部署已有的专属环境，确认没有在线应用或其他已提交的活跃 Job，四个 NPU 都空闲。以下命令在仓库根目录执行。填写本次实际私有 Ray generation，选择全新的 campaign，操作记录放在权限为 0700 的本地目录。命令会拒绝代际漂移、制品不符和已有工作负载。

```sh
TOOL=production/alternatives/9460/release/lifecycle.py
python3 "$TOOL" verify-artifacts
: "${RUN:?填写预期的专属 Ray generation}"
: "${CAMPAIGN:?填写本次唯一小写字母数字 campaign，例如 release260a}"
STATE="$HOME/.local/state/ride/releases/$CAMPAIGN"
python3 "$TOOL" run --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
python3 "$TOOL" status --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
python3 "$TOOL" stop --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
```

`run` 串行完成空集群核验、管理服务启动、关闭启动时的只读 observer、双模型文件检查、模型部署、Ready 与流式/非流式实测，然后按精确应用和 Job 卸载。它先跑基线、再跑候选、再回滚到原始基线管理程序。每次卸载核对四张 NPU 及空路由表。最后建立全新的 candidate 持续实例。命令退出后由 Ray Jobs 持续管理服务，实际模型地址写入 `service.live.json`。从可访问该 head 的授权工作区使用其 `result.endpoint` 加 `/v1/chat/completions`。独立 `status` 会重新生成，`stop` 仅接受同一状态目录、campaign 与 generation。

运行中断后用原命令及原状态目录继续。每步记录 UTC、执行命令、不可变版本和真实响应；终端上下文中的鉴权内容不作为日志导出。若远端已有 Job 但本地回执缺失，重复调用依赖原 SDK 的确定性 operation ID 与后端不可变 owner 文件。若部署无法 Ready，保留错误和 Job，请使用该阶段的 `*.manager.json` 与 `*.deploy.json`，按[双模型管理命令](../control/README.md)检查该 Job 后定向卸载。释放后的状态目录不能重用来创建新 run。

## 验收边界

`verify-artifacts` 可在本地完整物化并逐项校验真实 Git 制品。本次软件检查与单测记录在 [evidence](evidence)。针对 .6 的四代维护回归已完成，生产标签门槛仍待满足。该链条在预置的 9460 私有 Ray 环境上重装 RIDE 管理 capsule；干净系统安装、完整依赖可重建、正式负载和 P1–P9 总判定仍各自需要独立实机回执。Ray 2.60 的依赖元数据要求 FastAPI ≥0.133，当前 Ascend 环境使用经真实 HTTP 验证的 FastAPI 0.123.10/Starlette 0.50.0。平台锁与上游声明冲突仍需解决。[运行时兼容验证](../runtime/README.md)

## 使用本次 .6 候选

在仓库根目录执行。首次执行须选择独立的 campaign 和 0700 的状态目录。同一 campaign 的后续命令须沿用同一份锁。

```sh
TOOL=production/alternatives/9460/release/lifecycle.py
python3 "$TOOL" verify-artifacts --artifact-set v6
RUN=ride-9460-private-aaf2ac4617c8
CAMPAIGN=release260v6
STATE="$HOME/.local/state/ride/releases/$CAMPAIGN"
python3 "$TOOL" run --artifact-set v6 --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
python3 "$TOOL" status --artifact-set v6 --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
python3 "$TOOL" stop --artifact-set v6 --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
```

`verify-artifacts` 只读取本地 Git 对象。`run` 要求指定的私有代际四张 NPU 空闲、没有运行中的 Serve Application 或其他提交的活跃 Ray Job、管理端口空闲。P6 或其他验收仍占用工作区时，先等其完成交接。基线和回滚重建旧的 .1 管理环境。升级与最终持续服务从同一份 .6 wheel 分别安装独立的管理 capsule 及模型端文件，比较所有受锁定 Python 文件和包元数据。两处的 wheel SHA-256 都是 `a4b5b14152689bb6f213516013d2c367a4898efc73e595cb09b636b9cf3a9df0`。每个 candidate 的 manager 回执保留完整软件包清单。7B 权重使用已核验的专属 PVC 路径。工件与路径选择见 [artifacts6.json](artifacts6.json)。

候选的 0.5B 模型保留受权限控制的缓存接口，7B 保留真实引擎指标采样，两模型均从固定一个 Ready 副本起步。Serve 开放外部容量接口，实际执行边界由 Mod 的动作权限和单写者管控。部署会在公开模型入口交付前定向停止只读 observer，核对活跃 Mod 数为零。研究策略需要显式启动。使用 `service.live.json` 记录的授权模型接口。基线和候选的模型路由不同，升级和回滚均有停机窗口。

2026-12-04 UTC 的 `ride6maint` 在 9460 预置平台实测了 baseline、升级 .6、回滚、重新默认部署 .6。四个独立应用各完成两模型的流式和非流式调用，共 16 次。`run` 退出后，团队电脑通过 Coder 入口向两模型分别发送中文请求，各返回 6 个 token。公开 `stop` 终止了指定服务与管理 Job，四张物理 NPU 均无残留进程，外层 KubeRay Job 与四个 Pod UID 保持一致。四卡已交给后续隔离实验。最终团队长期服务使用新的 campaign。详见[独立审计](evidence/maintenance6/release-audit.json)、[源码与运行命令](evidence/maintenance6/receipts/)和[真实外部调用](evidence/maintenance6/external-client/)。基础平台 FastAPI 元数据冲突仍在支持矩阵中，仓库未签发生产 Release Tag。

最终持续实例启动后，在已登录 9460 的团队成员电脑执行下面的命令。它会为该次测试打开专属的本地 Coder 端口转发，读取部署回执中的真实应用路径，向两个模型各提交一条中文请求，再关闭本次转发。每次结果使用新目录保存，含两个模型的实际返回、token 数和对应模型 Job。推理请求无限等待，转发生效检查有单独的运维期限。

```sh
python3 production/alternatives/9460/release/client.py --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
```

### .6 已知的流式故障边界

在这份 wheel 的 9460 正式混跑中，杀副本窗口出现了 HTTP 200、已返回首 token、随后缺少用量与 `[DONE]` 的请求。同一限流层的 HTTP 状态和 SQLite 当时均报告 `unknown_requests=0`。使用相同 wheel 在隔离的 Uvicorn 实验中复现了 HTTP 正常 EOF、SSE 不完整时的错误记账。后续源码 `e83d6ff` 将这种状态保守记为未知。.7 已在真实 7B 首个内容帧之后终止副本，客户端缺少完成标记与用量；API 和 SQLite 的未知请求均从 0 增至 1，替换后的副本真实生成 12 个 token。[.7 客户端与双账本核对](../qualification7/evidence/independent-interruption.json)

本节的历史部署、回滚和 P6 操作继续绑定所列的 .6 wheel。客户端须验证完整流，生产发布判定继续保留此失败。[真机读回](../study/mixed-evidence/metrics6cross-live-incomplete.json) · [隔离复现](../study/mixed-evidence/metrics6-eof-regression.json)

### 验证公开停止入口并留下新部署

`run` 在升级和回滚验证后保留候选服务。验收人员先调用 `status` 和授权客户端，随后运行下列命令核验公开停止入口。全新的 campaign 仅执行候选的标准部署流程，再次验证实际模型生成后交给团队使用。两个状态目录和所有生产证据分别保存。

```sh
python3.12 "$TOOL" stop --artifact-set v6 --expected-run "$RUN" --campaign "$CAMPAIGN" --state "$STATE"
FINAL_CAMPAIGN=ride6service
FINAL_STATE="$HOME/.local/state/ride/releases/$FINAL_CAMPAIGN"
python3.12 "$TOOL" serve --artifact-set v6 --expected-run "$RUN" --campaign "$FINAL_CAMPAIGN" --state "$FINAL_STATE"
python3.12 production/alternatives/9460/release/client.py --expected-run "$RUN" --campaign "$FINAL_CAMPAIGN" --state "$FINAL_STATE"
```

`stop` 只核对并卸载当前 campaign 已生成的具体模型、管理 Job 及服务端口。独立 `serve` 要求同一专属代际四卡空闲、无其他运行中作业。它不重复执行升级/回滚试验。

### 从归档使用发布工具

候选归档内含基线、升级和回滚所需的历史文件，按原锁文件中的 SHA-256 保存。解包后在归档根目录验证，无需 Git 历史。目标工作区上的基础运行时和模型权重仍按前述部署要求准备。

```sh
python3.12 production/alternatives/9460/release/lifecycle.py verify-artifacts --artifact-set v6
```

实测源码 `b7b8647adb77` 的候选归档 SHA-256 为 `064df8fdd977380fab46208a0770580ff5d0c02ca9113818d08c536aa317172a`。在无 Git 元数据的临时目录，legacy 与 v6 两套基线及候选均通过校验。改变一份归档副本的锁定文件后，命令退出 1 并报告 `frozen file changed: production/alternatives/9460/control/dual-artifacts.json`。线上回滚和安装的实机证据见本页的 `ride6maint` 记录。

### 图模式结束后恢复团队服务

本次持卡方通过 `graph6/final-handoff.json` 交还所有权，并给出该文件的 SHA-256。交接前不运行下列命令。收到明确交接后，在仓库根目录将 `HANDOFF_SHA` 设为对方给出的完整值，再运行一次。跨会话恢复继续使用同一条命令和默认状态目录。

```sh
python3.12 production/alternatives/9460/release/final_service.py --accept-handoff-sha256 "${HANDOFF_SHA:?需要已交接的 SHA-256}"
```

入口核对主实验、stock 实验、负例与缺失窗口、原始证据哈希、实验 Job 的实际终态、授权管理 Job 和四个物理 NPU 的进程。核销后使用既有 `serve` 命令重建安全默认的 .6 双模型，全程不启动研究策略。随后在 Mac 上经 Coder 端口转发调用两个模型并保留真实 token 和文本。操作状态位于 `~/.local/state/ride/releases/ride6service`。通过后，团队使用说明、入口、定向停止命令及外部客户端原始回执将写入 `production/alternatives/9460/release/evidence/longterm6/`。此前的 `ride6maint` 已停止；其证据保存在独立目录。

当前 .7 使用 `--artifact-set v7`，接受 `generation3/graph7/final-handoff.json` 的 SHA-256。其管理 Runtime、清单和服务目录与 .6 分开。该入口先在 `ride7accept` 实际运行基线、升级 .7、回滚、默认服务、Mac Coder 调用、定向卸载和四卡物理核销，再在 `ride7service` 启动授权用户使用的全新实例。端点及已验收的停止命令将在 `release/evidence/longterm7/USAGE.md` 生成。两次操作的状态目录须保留。

```sh
python3.12 production/alternatives/9460/release/final_service.py --artifact-set v7 --accept-handoff-sha256 "${HANDOFF_SHA:?需要 graph7 持卡方明确交接的 SHA-256}"
```

P6 持卡人在 `graph7/final-service-owner.json` 写入 `handoff_to=serving`、`released=true`、实际 generation、Runtime、管理 Job 和已复核的 `final_handoff_sha256` 后，通过原子重命名交接。若主机中断且之前的等待进程已退出，下面的一次性命令可恢复等待。它在交接前仅读本机文件，收到的 SHA-256 与最终原件一致时，才执行上述 `v7` 验收与发布。

```sh
python3.12 production/alternatives/9460/release/await_final_service.py --wait
```
