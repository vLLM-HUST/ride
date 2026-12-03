# 2026-12-04 · 命令与观察记录

时间使用 Asia/Shanghai。所有远程操作仅查询。Coder 和 SSH 返回分别保存。未提交 GPU Job。

| 命令 | 预期 | 观察 |
|---|---|---|
| coder --global-config ~/.config/coder-9455 list 'owner:me' | 查询工作区 | 语法错误，已保留 coder-9455.log；改用 --search。 |
| coder --global-config ~/.config/coder-9455 list --search owner:me -c workspace,template,status,healthy | 归属清单 | workspaces-9455.log，未登录。 |
| coder --url https://coder-9455.sage.org.ai list --search owner:me -c workspace,template,status,healthy | 当前入口与系统已有会话 | 9455-keyring-cli.log，服务端应答，拒绝已退出或过期会话。 |
| coder --global-config ~/.config/coder-9450 list --search owner:me -c workspace,template,status,healthy | 兼容平台归属清单 | workspaces-9450.log，EOF。默认配置重试亦返回 EOF。 |
| ssh -o BatchMode=yes -o ConnectTimeout=5 -o StrictHostKeyChecking=yes HOST 'hostname; id -un; nvidia-smi --query-gpu=name,memory.total,memory.used,utilization.gpu --format=csv,noheader' | 物理设备快照 | campus-*.log 与 .exit。HOST 为 campus-50007、50030、50031、50032、50033、50034 六个别名。 |
| ssh HOST 'command -v ray; python3 -V; python3 -m pip show ray vllm' | 检查默认用户环境 | runtime-campus-*.log 含实机查询原件；tm1/tm2 另使用 importlib.metadata.version("ray")。端口检查覆盖宿主网络 8000/8265/6379。 |
| python3 -m unittest discover -s acceptance -p test_verify_v01.py -v | 检测假成功、缺失及归因错误 | verifier-tests.log，5 项通过。 |
| PYTHONPATH=src python -m pytest -q tests | RIDE 软件回归 | ride-tests.log 初轮 120 项；新增测试初次导入失败见 ride-tests-final.log；修正后 ride-tests-corrected.log。 |
| uv build --wheel --out-dir WHEEL_DIR PACKAGE | 构建三个独立发行包 | build.log，controller 由固定候选提交的 git archive 构建。 |
| uv pip install -p CLEAN_PYTHON 'ray[serve]==2.60.0' pyyaml WHEEL_DIR/*.whl | 新环境安装 | install.log、wheels.sha256。 |
| CLEAN_PYTHON acceptance/check_serve_provider.py | 官方构造器加载真实包 | frozen-wheel-binding.log。另通过 importlib.metadata 加载模型服务适配器和第四个 Mod。 |
| python3 benchmarks/v01/programs.py trace --trace NEW_FILE | 离线生成独立输入 | calibration-v2.jsonl 与 calibration-repeat.jsonl 使用 seed=42，cmp exit=0。较早实现的 trace 保留在 calibration-arrivals.jsonl。 |
| PYTHONPATH=src bash scripts/one-click.sh v01-deploy acceptance/v01-target.json acceptance/runs/v01-preflight | 进入目标身份检查 | deploy.json，exit=3，执行在远端写入前结束。 |
| PYTHONPATH=src bash scripts/one-click.sh v01-accept acceptance/v01-target.json acceptance/runs/v01-preflight | 从正式入口校验端点 | accept.json，exit=3，未获得模型响应。 |
| PYTHONPATH=src bash scripts/one-click.sh v01-cleanup acceptance/v01-target.json acceptance/runs/v01-preflight | 对本次精确 Job 做条件停止 | cleanup.json，exit=3，本次无 Job；另有两份 dry-run，exit=0。 |
