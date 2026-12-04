# 在 9460 使用 RIDE

9460 承接原合同的 P1–P9。门槛、分母、校准与三次交错重复仍以 [原合同](../../ACCEPTANCE.yaml) 为准。实机启动和正式性能结果在[当前报告](report.html)中分别列示。

## 模型访问

工作区为 `admin/myc-ride-prod-260`。模型端口 18671、私有 Ray Dashboard 18675、RIDE 管理端口 18676 均在工作区内部。具备工作区权限的用户可以从自己的电脑建立端口转发。

```bash
coder --global-config "$HOME/.config/coder-9460" port-forward admin/myc-ride-prod-260 --tcp 127.0.0.1:19460:18671
```

在第二个终端运行下列命令，输出文件须为新路径。它通过模型列表确定模型可用，再对真实 Chat 完成一次无业务超时的请求，保存原始 OpenAI 响应、token 用量及请求 ID。

```bash
python3 production/alternatives/9460/client_probe.py /tmp/ride-9460-my-chat.json
```

单模型启动阶段使用 `http://127.0.0.1:19460/myc-ride-9460-qwen/v1`。正式双模型应用使用另一条应用路径，须以 [RIDE 模型所有权和验证手册](control/README.md) 及实际运行回执为准。端口转发可用 Ctrl-C 关闭。停止服务需要带原始 Job 身份的定向停止命令，详见 [Serve 操作手册](serving/README.md) 与 [专属运行时手册](runtime/README.md)。

## 实验身份

- 资格环境使用私有 Ray 2.60.0、vLLM 0.23.0+empty、vLLM Ascend 0.23.0.post1。基础平台 Ray 2.48 负责工作区预留。以两套 Dashboard 的直接读取判定 Job 归属。
- 四个 NPU Pod 分布在两台 910B2 物理机上。设备成本按 NPU 秒报告。多副本实测通过请求 ID、实际 Serve Replica 与物理节点关联。
- 0.5B 模型来自固定 Qwen 官方版本，权重和分词器由当前四个 Pod 分别核对。[模型锁](model-05-lock.json)
- 7B 复用历史合同对应的配置、索引及分词器字节，并独立核对上游模型分片。此前 9455 没有留下完整权重文件哈希，因此只能按当前锁报告分片来源和字节身份。[历史文件来源](model-7b-historical-assets.json) · [权重来源](model-7b-shards.json)
- 调度迁移只改本次工作区的 worker 分组，两次调整间保持总量不超过四卡。原组先从三台缩到一台，再在另一台物理主机创建两个 worker。[实际回执](topology-change.log)
