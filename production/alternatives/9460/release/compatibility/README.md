# Ray 2.60 / vLLM 0.23 / vLLM-Ascend 0.23 的 HTTP 依赖交集

**9460 的这三份实际安装包不存在共同满足的 FastAPI 版本。** 从私有 head 读取各包的 dist-info/METADATA 与 SHA-256，按 wheel 的 extras 语义选取 `ray[serve]` 或 `ray[llm]`。Ray 要求 FastAPI ≥0.133.0、Starlette ≥1.0.1。vLLM 要求 0.115.0 ≤ FastAPI <0.137。vLLM-Ascend 要求 FastAPI <0.124.0。独立解析器直接报告无解，退出码为 1。[实际安装元数据](installed.json) · [解析输入](web-constraints.in) · [解析输出](resolver.log)

在 Mac ARM64 / CPython 3.12.14 的两个独立临时环境分别安装 Ray Serve 2.60.0，用全新 CPU Ray cluster 启动普通 Serve FastAPI ingress。真实 HTTP 请求经过 Proxy 与独立 Replica 进程。该探针覆盖跨进程序列化和路由绑定，模型后端另有现场证据。

| FastAPI | Starlette | driver PID | replica PID | HTTP | 证据 |
|---|---|---:|---:|---:|---|
| 0.133.0 | 1.0.1 | 48256 | 48376 | 200 | [原始输出](cross-min.log) |
| 0.136.1 | 1.10.0 | 48077 | 48203 | 200 | [原始输出](cross-136b.log) |

两个组合均违反当前 vLLM-Ascend 的 FastAPI 上界。已有 9460 真实 OpenAiIngress 反序列化测试中，FastAPI 0.165.1/Starlette 1.10.0 返回 HTTP 400，FastAPI 0.123.10/Starlette 0.50.0 返回 HTTP 200。后者另有真实 NPU 生成证据，但违反 Ray 的 FastAPI 和 Starlette 下界。[OpenAiIngress 对照](../../serving/real-ingress-ab-with-compat.log) · [模型服务](../../serving/README.md)

复核以下命令仅使用本地临时 CPU 环境。两个组合分别运行，每次换一个新目录。私有 9460 环境没有因本次试验而安装包、变更模块或重启服务。

```sh
HERE=production/alternatives/9460/release/compatibility
uv pip compile "$HERE/web-constraints.in" --python 3.12
D=$(mktemp -d /tmp/ride-cbv.XXXXXX)
uv venv --python 3.12 "$D/venv"
uv pip install --python "$D/venv/bin/python" 'ray[serve]==2.60.0' 'fastapi==0.133.0' 'starlette==1.0.1' httpx
"$D/venv/bin/python" "$HERE/cross_process.py"
```

完整依赖锁验收仍为 BLOCKED。要消除该阻塞，需要获得约束有交集的经验证平台组件版本，或由相关软件维护方修订已验证的依赖范围并重新构建软件包。不能仅更换平台镜像某个 FastAPI pin 宣布修复。
