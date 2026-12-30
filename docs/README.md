# RIDE 文档导航

RIDE 是控制面，Controller 是独立进程，Ray 是执行底座。

| 目录 | 推荐阅读 |
| --- | --- |
| 入门 | [从 SDK 到两个 Controller](guides/FIRST_CONTROLLER.md)、[SDK 接口](guides/SDK.md) |
| guides/ | [CLI 快速开始](guides/CLI_QUICKSTART.md)、[安装与部署](guides/INSTALL_AND_DEPLOY.md)、[一键验收](guides/ONE_CLICK_ACCEPTANCE.md)、[Controller 开发](guides/CONTROLLER_DEVELOPMENT.md) |
| reference/ | [CLI 与管理 API](reference/RAY_CLI_AND_API.md)、 [开发契约](reference/DEVELOPMENT_CONTRACT.md)、[部署边界](reference/DEPLOYMENT_POLICY.md)、[验收过程](reference/ACCEPTANCE_PROCEDURE.md)、[框架规范](reference/FRAMEWORK_SPEC.md) |
| archive/ | 历史部署、实验与发布记录；不是当前部署规范 |

[项目成果一页总览](https://github.com/vLLM-HUST/request-throttling-controller/blob/main/docs/PROJECT_INDEX.md)

临时 drawio 发布回执、预览图片和生成中间文件放 `results/document-publishing/`。
新增文档按用途归类，顶层只保留导航；不把工具 JSON 输出当规范文档。

## Independent controllers

- [统一技术设计](architecture/INDEPENDENT_CONTROLLERS.md)
- [跨项目统一路线图](architecture/CONTROLLER_ROADMAP.md)

项目目标与阶段验收：[RIDE 项目中长期规划](PROJECT_PLAN.md)；任务执行状态统一在[跨仓库路线图](architecture/CONTROLLER_ROADMAP.md)。

[U3 多副本路由研究与 workload 评审](architecture/u3-routing/README.md)
