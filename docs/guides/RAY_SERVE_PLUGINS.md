# 在 Ray Serve 上装配 RIDE 控制器

Ray 2.60 的 Serve 配置可指定应用构造函数。RIDE 提供 `ride.sdk.serve:build_application`，由已安装的 Python 分发包通过 `ride.serve_applications.v1` 注册构造函数。输入是 YAML 中的 options 字典，输出是通过 Deployment.bind() 创建的 Ray Serve Application。名称缺失、重复、未安装或类型不符均在构造阶段报错。插件作者负责 options 校验。Serve 负责实例化副本，控制器拥有自己的策略状态。

限流层包注册了 request-throttling 和 request-throttling-model。参考 [部署配置](../../examples/ray-serve-llm-request-throttling.yaml) 构造一个 CPU 限流层和两个各有一个模型副本的应用，同一模型的两个副本拥有独立 KV 缓存。配置中的 HEAD_ADDRESS 要换成限流层可达的 head 地址。上游 ThunderAgent、模型目录、vLLM、Ray Serve LLM 和两个插件包均须在对应运行环境可用。真实请求经过限流层的 HTTP 入口转发到具体模型；与原生 LLMServer 内部的路由回调属于两条集成路径。

新增应用型控制器时，在自己的 pyproject.toml 注册构造函数，在部署配置选中其名称即可。外部独立进程的启动和探测继续使用 ride.controllers。涉及原生副本选择的策略需对接 RequestRouter，涉及 KV 观测或操作的策略需由模型引擎提供相应数据和执行接口。多策略同时作用于同一请求时的决策顺序与冲突处理仍需定义。

## 验收范围

在装有本次两个包和官方 ray[serve]==2.60.0 的 Python 环境运行 `python acceptance/check_serve_provider.py`。检查包括三条配置通过 Serve schema、加载已安装的限流层插件并绑定部署、拒绝缺失与未知插件。检查不启动集群。GPU 模型启动、无限业务等待、端到端请求、RIDE 生命周期管理和 SWE 性能需在目标集群分别验收。
