# RIDE Python SDK

这里是 `ride.sdk` 的源码，随主仓的 `ride-control-plane` 分发。安装步骤见[仓库快速开始](../../../README.md#跑通第一条请求)。在插件中导入[公开符号](./__init__.py)，不要把整个目录复制到插件仓库。

```python
from ride.sdk import PythonControllerAdapter

class Adapter(PythonControllerAdapter):
    module = "my_controller"
    role = "my-router"
```

在插件的 pyproject.toml 注册类型。上面的类放在 `my_controller/adapter.py`，进程入口放在 `my_controller/__main__.py`。

```toml
[project.entry-points."ride.controllers"]
my-router = "my_controller.adapter:Adapter"
```

管理进程调用 `command(spec)`，执行进程用 `load_configuration` 校验配置文件。管理进程随后通过 `probe(spec)` 访问健康、身份和状态接口。业务处理逻辑由插件实现。[接入契约](../../../docs/guides/CONTROLLER_DEVELOPMENT.md) 说明每个接口需要返回哪些字段。

- [接口索引与操作约束](../../../docs/guides/SDK.md)
- [双插件联调与部署](../../../docs/guides/FIRST_CONTROLLER.md)
- [可运行的调用代码](../../../examples/controller_walkthrough.py)
