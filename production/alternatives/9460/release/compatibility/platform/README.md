# 9460 P2/P9 平台构建资格

**BLOCKED。** 检查了实际工作区镜像、团队平台仓库、内网 registry 和上游 Ascend 0.23 发布分支，未发现可直接干净部署本合同栈且依赖可解的现成构建。

| 实际组件 | 可复核结果 |
|---|---|
| KubeRay 和镜像 | RayCluster UID d78af184-4292-470a-91a7-1b631a1de800，spec.rayVersion 为 2.48.0，head 镜像 digest 6fcc1089cdf359b477edc14e8603b0d60b438cdbf049519ec7952e7678b8a558。Ray 2.60.0 在专属 PVC 环境内运行。registry 的 rayfull 仓库只有 npc-9443-1121；另两类 Ray 镜像仅有 2.48.0 CPU 标签。|
| 平台源码 | npu-private-cloud 0af98828c2fc9024863224a5bbbe75b4cd10a5ff 的模板配置镜像，平台文档支持外部构建后导入内网 registry。该提交仅跟踪 RDMA Dockerfile，未定位到该 rayfull digest 的完整可重现构建配方。本地模板有其他人的未提交修改，未改动。 |
| Web 依赖 | Ray Serve 2.60.0 的 FastAPI 下限 0.133.0 与 vLLM-Ascend 0.23.0.post1 的上限 <0.124.0 相斥。裸 Ray 的 pip check 不求解未安装的 extras，不能作为验收。 |
| 模型引擎依赖 | 独立于 Web 冲突，ray[llm]==2.60.0 明确固定 vllm[audio]==0.29.0；任务冻结 vLLM 0.23.0。即使 Web 区间得到解决，默认 LLM extra 仍无解。ray[serve] 不声明此 0.29.0 pin，若选该构建必须按团队维护的 0.23 适配栈单独支持、锁定与实际回归。 |

[真实包元数据及 Git SHA](installed.json) · [RayCluster、容器、registry 与平台源文件记录](platform-and-upstream.json)

上游在 PR #5047 中引入 FastAPI 限制，当时验证目标为 vLLM 0.12.0。实机插件源 SHA 与 0.23.0.post1 标签完全一致。0.23.0 标签、0.23.0.post1 及当前 0.23 发布分支 c399628f 都保留该限制，已分别核验其构建依赖与运行依赖两个文件。历史限制的年限无法证明去掉它已安全。[引入限制的官方 PR](https://github.com/vllm-project/vllm-ascend/pull/5047) · [0.23 发布分支运行依赖](https://github.com/vllm-project/vllm-ascend/blob/c399628f2e5d7ff4905aed32d0efce266eb3bf20/requirements.txt) · [构建依赖](https://github.com/vllm-project/vllm-ascend/blob/c399628f2e5d7ff4905aed32d0efce266eb3bf20/pyproject.toml)

## 最小修复与验证入口

1. 平台维护者在独立 ARM64 构建机上使用实机上游源码 1cdb8c4d 的 Dockerfile.openEuler，其基础环境为 CANN 9.1.0、910B、openEuler24.03、Python3.12。先固定上游基础镜像 digest、平台安装 Ray 与 Coder 的实际配方、源码与 wheel 清单。没有对应 rayfull 配方时保留可追溯缺口。
2. 在兼容性分支中先证明 FastAPI 0.133.0、Starlette 1.0.1 的真实 OpenAiIngress 序列化、模型目录和生成均正确。现有最小 CPU Ray ingress 在这个组合返回 200，标准模型 OpenAiIngress 与 NPU 生成尚未在这个候选上通过。现有 0.165.1 组合在真实路由收到 query.self 400，故跨进程路由需专门回归。确定修复后提交可维护的源码改动，并由组件维护方发出有唯一版本的新 wheel。若目标为团队 0.23 构建，明确选择 ray[serve]、固定 compat023 与整个模型服务依赖。若声称标准 ray[llm] 兼容，还需 Ray 维护方支持 0.23 的依赖和接口。
3. 取支持新组合的真正制品，在空 Linux ARM64 环境生成带哈希的全量锁，按锁安装并用 pip check，再跑 OpenAiIngress 跨进程检查及 NPU 上两模型真实流式与非流式请求。通过后在独立平台模板上复测 RayCluster Ready、Jobs、授权端口、升级/回滚/定向卸载。当前专属 PVC 成功提供模型，只能支持已有运行组合的功能结论。

复核下列命令。第一条在现行冻结环境预期退出 1。后二条是未来隔离候选的最低构建门槛，需要平台提供包含有效新组件的 requirements.in；不能使用 --no-deps 或改写安装后的 dist-info 跳过。

```sh
uv pip compile production/alternatives/9460/release/compatibility/web-constraints.in --python 3.12
uv pip compile requirements.in --python 3.12 --python-platform aarch64-unknown-linux-gnu --generate-hashes -o release.lock
python -m pip install --require-hashes -r release.lock && python -m pip check
```

[历史 CPU 和实际模型入口对照](../README.md) · [OpenAiIngress 原始响应](../../../serving/real-ingress-ab-with-compat.log)

### macOS 上的真实 OpenAiIngress 补验

现成的隔离环境中，Ray 2.60.0、FastAPI 0.133.0 和 Starlette 1.0.1 三项版本一致。直接执行上游 OpenAiIngress import 在 pyarrow.fs 失败，现场盘点同时缺 vLLM、PyTorch。独立调用 uv 的本机二进制解析器确认 vLLM 0.23.0 无 macOS ARM64 可用 wheel。没有改动现有临时环境的依赖。实际 OpenAiIngress 目录路由和跨进程测试在这个组合仍为 **BLOCKED / 未执行 HTTP**。[三项版本、引擎依赖与退出码](local-catalog-attempt.log) · [上游直接 import traceback](local-real-ingress-import.log) · [本机 wheel 解析](local-mac-vllm-wheel.log)

已经提供真实目录探针。在有独立、受支持的 0.23 构建环境时运行 `python production/alternatives/9460/release/compatibility/platform/local_catalog.py`。它使用版本锁和项目已有的 compat023，创建独立 CPU Ray 实例与 loopback 端口，通过实际 OpenAiIngress 访问 `/v1/models` 与单模型详情，并记录真实 Replica PID 与 driver PID。探针以一张测试模型目录记录验证 HTTP，不加载权重、不产生 token；同一软件组合的真实 NPU 模型生成和干净安装仍需独立执行。
