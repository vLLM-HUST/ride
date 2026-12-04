# 从公开 SDK 构建独立 Mod

这个包在自己的 RuntimeState 中记录模型 Job 的 Ready 变化。首次发现新的 Job 或就绪状态时产生一条待确认告警。授权操作员可以确认该变化。确认状态和动作回执由 SDK Journal 持久化，重复提交同一动作以及 Job 重启均保留结果。Mod 通过公开模型 describe 接口读取状态，模型或其他 Mod 的写凭据不进入插件。当前部署要求管理服务与 Mod Job 位于同一个 head，使用独占回环端口和跨 Job 持久文件。

从 RIDE 仓库根目录安装生产候选 wheel 与独立插件。生产复部署使用 release 锁中的已构建 wheel。本地构建命令用于普通开发者修改插件后重新打包。

```sh
uv venv --python 3.12 /tmp/my-ride-developer-env
uv build --wheel production/review/readiness-mod --out-dir /tmp/my-ride-mod-dist
uv pip install --python /tmp/my-ride-developer-env/bin/python production/wheels/ride_control_plane-0.3.5rc2-py3-none-any.whl /tmp/my-ride-mod-dist/*.whl
/tmp/my-ride-developer-env/bin/python -c 'from importlib.metadata import entry_points; print(entry_points(group="ride.controllers",name="readiness-history"))'
```

在 RIDE 管理解释器及该 Mod 的 Ray Job 执行环境均安装同一个插件 wheel。管理进程需要发现 entry point，Job 的解释器需要能够执行对应 module。配置文件和确认状态数据库放到该运行独占、head 可访问的持久目录。每次使用新的运行名称和目录。下列检查命令由 head 上的操作员执行。环境变量指向实际已注册模型的逻辑名称、模型 ID 和既有管理端口；密钥参数只接收已配置的文件路径。

```sh
python production/review/developer_accept.py --id review-team-a \
  --management "$RIDE_ORIGIN" --dashboard "$DASHBOARD_ORIGIN" \
  --model-service "$RIDE_MODEL_RESOURCE" --model-id "$MODEL_ID" \
  --endpoint http://127.0.0.1:18772 --output "$OWNED_STATE/workflow-a" \
  --manager-token-file "$MANAGEMENT_KEY_PATH" --dashboard-token-file "$DASHBOARD_KEY_PATH"
```

该命令验证实际模块发现、精确 Job 条件、403、确认状态、去重、恢复、定向停止与前后模型生成。作业失败时保留证据和状态目录。它不会卸载共享 Python 环境里的包。实际包卸载应由拥有该专属 Python 环境的操作员执行，随后检查整个 RIDE status、停止对象身份和模型实际回复。

## 在开发机复现软硬件边界

CPU 软件检查会启动独立、绑定回环的本机 Ray 2.60.0 和 RIDE 进程，模型显式使用 SDK 仓库的 mock fixture。该命令还会在 Job 退出之后从本次新建的临时解释器物理卸载**第三方插件**，再次读 Runtime 和模型。它要求解释器路径匹配临时目录的所有权标记。输出目录须尚未存在。实际硬件验收必须另外运行上一节命令，采用真实模型并由独立观察者核验引擎。

```sh
venv_path=$(mktemp -d /tmp/ride-p8-venv.XXXXXXXX)
run_parent=$(mktemp -d /tmp/ride-p8-run.XXXXXXXX)
uv venv --python 3.12 "$venv_path"
uv pip install --python "$venv_path/bin/python" 'ray[default]==2.60.0' production/wheels/ride_control_plane-0.3.5rc2-py3-none-any.whl production/review/dist/ride_readiness_history_mod-0.1.0-py3-none-any.whl
"$venv_path/bin/python" -c 'from pathlib import Path; import sys; p=Path(sys.prefix).resolve(); (p/".ride-review-owned").write_text(str(p))'
"$venv_path/bin/python" production/review/cpu_check.py "$run_parent/session" --uninstall-owned-venv
```

原始验收协议见 [CRITERIA.md](CRITERIA.md)，四卡原件重算入口为 [audit_prior.py](audit_prior.py)。历史实验、CPU 软件验证、生产最终硬件运行在 [独立审查结果](FINDINGS.md) 中分别列示。

在专属且可丢弃的管理/Job 共用 Python 环境中，通过环境所有者执行包卸载，再从同一解释器取证。若二者使用不同环境，分别在各个由本次测试独占的环境检查已卸载。第三方包的物理移除只针对该独占环境。

```sh
uv pip uninstall --python "$RIDE_DISPOSABLE_ENV/bin/python" ride-readiness-history-mod
"$RIDE_DISPOSABLE_ENV/bin/python" production/review/uninstall_check.py \
  "$OWNED_STATE/workflow-a" --management "$RIDE_ORIGIN"
```
