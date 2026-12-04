# 9460 专属 NPU 工作区的 Ray Serve LLM 模型服务

入口使用 `ray.serve.llm.build_openai_app`。Ray Serve 的 OpenAI ingress 调用 LLMServer，模型副本依靠 Ray 自定义资源 `NPU: 1` 调度，vLLM-Ascend 以单进程组执行 Qwen2.5-0.5B-Instruct。应用名为 `myc-ride-9460-qwen`。推理端口为 18671，受保护的管理端口为 18675，两者均留在专属工作区内。Token 由 head 从私有文件读取。

9460 当前模板提供 Ray 2.48.0，专属 PVC 上的 Ray 2.60.0 由上层 Ray Job 管理。与 9450 的参考部署共用 vLLM 0.23 的导入兼容代码、worker setup hook、NPU actor 资源和 CPU placement group。当前镜像的源目录、兼容前后实际导入位置、Ascend 插件与可见卡数分别在 [image-interfaces.json](image-interfaces.json)、[engine-interface-audit.txt](engine-interface-audit.txt) 和 [compat-preflight.log](compat-preflight.log)。[staging-log.txt](staging-log.txt) 记录投递至专属 PVC 的文件 SHA。

## 生命周期与读回

下列命令在 `admin/myc-ride-prod-260` 的 Ray head 执行，前提是独占资源、模型校验和父级 runtime 已完成检查。远端路径已与专属 workspace UID 和 GCS 绑定。通过运营入口查看 `job.py status` 及 `job.py logs`。提交命令以源码 SHA 生成唯一 submission ID，中断后查询同一 Job。

```sh
ROOT=/workspace/home/ride-production-260
GCS=10.244.2.26:18379
"$ROOT/venv/bin/python" "$ROOT/serving/protected_run.py" job.py submit --gcs "$GCS"
"$ROOT/venv/bin/python" "$ROOT/serving/protected_run.py" job.py status --gcs "$GCS"
"$ROOT/venv/bin/python" "$ROOT/serving/protected_run.py" job.py logs --gcs "$GCS"
"$ROOT/venv/bin/python" "$ROOT/serving/protected_run.py" verify.py --gcs "$GCS"
"$ROOT/venv/bin/python" "$ROOT/serving/protected_run.py" job.py remove --gcs "$GCS"
```

`verify.py` 逐项核对 Serve Application epoch、LLMServer 的 Ready 数、GCS Actor ID、节点、PID、流式及非流式输出、真实 token usage 和副本同一台 NPU 的实际进程。定向卸载检查写入当前代际的 `owner-<run>.json` 的 GCS、源码 SHA、提交 Job 和应用 epoch 后删除指定 Application，再停止相应 Job。若部署在写入 owner receipt 前失败，先以 Dashboard 和 Ray Job 原件定位，保留现场。

此路径使用真实 NPU，和四张 A6000 的已冻结性能协议分别验收。

## 已复核的初代结果

模板的外层 Ray 地址会优先于 SDK 显式 URL。两次早期模型 Job 进入本次专属工作区的外层，其终态为 FAILED 和 STOPPED。[读回](outer-release-final.json) 后续提交改走固定 Dashboard HTTP API，先读取 `/api/version` 再 POST 并按同一 Dashboard 回读 source 和 Job。

初代私有集群成功加载真实权重。Serve 独立状态为一个 HEALTHY 模型副本和一个 HEALTHY OpenAiIngress；从 LLMServer handle 生成了 “The capital of France is Paris.”，输入 36、输出 8 token。[生成原件](direct-probe.log) 同一应用经 OpenAI HTTP 的 GET 和 POST 都返回 400，错误位置是 `query,self`。[HTTP 原件](http-path-diagnosis.txt)

在真实 Ray 2.60 的 `make_fastapi_ingress(OpenAiIngress)` 上，将同一个 ASGI 应用序列化交给全新 worker 后做 GET。FastAPI 0.165.1 和 Starlette 1.10.0 返回相同 400；镜像内 0.123.10 和 0.50.0 返回 200。单进程用例在两套组合上都返回 200。[跨进程复现](real-ingress-ab-with-compat.log) [同进程对照](fastapi-ab.log) 第二种组合超出 Ray 2.60 所声明的 FastAPI 版本范围，作为本专属环境的兼容例外记录。

初代 Ascend 库的环境变量 logger 会记录私有凭证值，导出数据已遮盖并按凭证指纹扫描。[导出检查](export-audit.txt) 初代应用已按 owner 释放。[卸载与读回](first-private-run/app-events.jsonl) 第二代禁用了该 logger，轮换了私有凭证，并改为四个节点跨两台物理机。上线后的原始日志由 runtime 的互相独立的四节点检查核验。


## 第二代跨物理机实测

2026-12-04 12:28 UTC，从位于 host-5 的单一入口，独立调用了 host-4 上的 Qwen2.5-0.5B-Instruct。非流式 HTTP 200 耗时 0.425 秒，流式 HTTP 200 耗时 0.415 秒并读到 SSE 结束标记。两次均生成 “The capital of France is Paris.”，每次实际输入 41 token，输出 8 token。两次请求的 X-Request-ID 均能在同一真实 LLMServer 的 Serve access log 找到。该副本调度节点的 `npu-smi` 显示 PID 2216 的 VLLMWorker 占用 22117 MiB。每种请求只有一次独立采样，这两项时长只描述该次烟测。[证据摘要](smoke-summary.json) · [独立读回](verified.log) · [Serve 和引擎日志](private-job.log)

此烟测覆盖单模型单副本。RIDE-managed 双模型、可编程 Mod 和长期服务的验收使用独立的发布与卸载记录。
