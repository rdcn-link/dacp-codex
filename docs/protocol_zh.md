# DACP 协议

[English](protocol.md) · [文档目录](README_zh.md)

DACP（Data Access and Collaboration Protocol，数据访问与协作协议）定义客户端、数据节点和协作调度节点之间的数据访问与计算协作约定。本项目实现建立在 Apache Arrow Flight 之上：Flight 提供传输机制，DACP 规定数据命名、元数据、读取语义、算子任务、身份授权和跨节点协作行为。DACP 是本项目的协议设计，并非 Apache Arrow 的独立标准。

[DACP 协议规范](protocol-specification_zh.md)定义了互操作所需的消息格式和执行生命周期。

## 数据与计算模型

服务器通过 Dataset 组织数据，通过 Item 描述可访问的对象。客户端先浏览元数据与服务器公布的能力，再选择读取视图。`bytes` 提供字节内容，`records` 提供具有 Arrow schema 的记录批次。文件格式与读取视图分别描述存储表示和访问能力；客户端不能仅凭文件后缀推断读取方式。组、表和多维变量等科学数据结构应由插件显式描述，不应隐式展开为记录。

作业包含 task；task 的 `id` 用于引用依赖，`title` 用于向用户说明用途。算子通过命名输入、输出端口消费和产生流。输入可以引用数据项或上游输出；结果不自动发布为新的 Dataset。普通节点与 Union 均接受标准 Job 提交；Union 使用自己的公开 URI 和可选逻辑节点 ID，并保留专用管理 API，见 [Union 代理服务](union-proxy_zh.md)。

## 传输分工

| 用途 | 当前传输 |
|---|---|
| Dataset 目录发现 | Flight `ListFlights`，返回公开 Dataset URI 及描述，不额外要求数据授权；目录可由插件动态提供 |
| 浏览、元数据与数据读取 | Arrow Flight；具体消息见技术参考和 protobuf 定义 |
| S3 兼容对象读取 | 独立 HTTPS 端口，SigV4 认证，只读；dataset 映射 bucket、bytes Item 映射 object，见 [S3 服务](s3-service_zh.md) |
| 普通节点作业执行 | Flight `DoExchange`，交换控制消息与结果流 |
| Union 成员凭据验证、状态和作业控制 | Flight `DoAction`，使用 `dacp.union.` 动作前缀及 JSON 消息 |
| Union 最终结果与节点间流读取 | Flight `DoGet`，使用相应 ticket |
| 算子仓库搜索、版本与制品下载 | HTTP/HTTPS |
| Union 管理只读看板 | HTTP；查询运行状态及历史，不能据此提交计算任务 |

Union 的共享传输模块对 JSON 消息实施 1 MiB 上限。具体动作、ticket 和字段以 [Union 协议](union_zh.md)、[技术参考](reference_zh.md)、`proto/dacp.proto` 和 `dacp-union-protocol` 实现为准。Job 交换在 Arrow 批次内承载执行帧。[协议规范](protocol-specification_zh.md#6-执行流编码)定义 Flight 封装，[算子流契约](https://github.com/rdcn-link/xstream-codex/blob/main/docs/operator-streams_zh.md)定义执行器进程接口。

DACP 与其可选 XStream 连接器共用 `xstream-dacp-protocol` 中的 Flight 客户端连接、证书、流量统计和 Arrow 视图传输实现。`dacp-union-protocol` 补充 Union 服务消息与路由。XStream 的通用执行 API 和引擎不依赖这两个传输模块。

## 身份、信任和授权

普通 Flight 客户端使用 TLS 和 Bearer Token。Union 访问成员使用双向 TLS 与节点签发的服务凭据。节点间流由精确执行计划授权，仅信任 CA 不授予访问权限。S3 使用独立的 SigV4 密钥。授权由服务器执行，与 SDK 类型无关。详见[安全方案](security_zh.md)。

## 跨中心协作

一个 Union Server 维护一个 Union。数据节点独立运行；Union 使用节点签发的凭据连接配置中的成员。Union 主动轮询节点状态，并按任务声明的依赖调度步骤。

例如，A 上的任务产生 `oa`，B 基于 `oa` 和本地数据计算 `ob`：Union 调度 A、B，A 到 B 的中间流直接在节点间传输，最终 `ob` 由 Union 转发给客户端。客户端不必直接连接 B；参与节点仍须满足证书验证及相应业务授权。

协作 DAG 按执行策略进行重试，并可复用显式输出检查点，客户端必须支持丢弃失败尝试的暂存结果。Sink 在所有成员完成处理后统一进入提交阶段，提交开始后禁止自动重试。状态、流量和任务标题可在看板及执行记录中查看。

## 流与持久化

调用方应逐批消费结果并及时关闭流。取消、超时或下游失败必须释放上游读取与执行资源。已经收到部分数据不意味着整个作业成功，客户端仍须检查流的最终状态。

节点和 Union 持久化执行元数据；Union 记录任务脚本和步骤状态。结果内容通过实时流交付，不作为历史结果文件保存；重启后不能从执行记录恢复结果流。存储位置、查询和重启处理见[执行记录](execution-history_zh.md)。

## 实现与扩展

公开契约、传输、授权、命名空间与资源管理由核心负责。数据后端、格式、结构化浏览和执行器通过插件扩展。增加表示类型或改变线协议时，应同步更新共享契约、服务端、Python/Scala 客户端、测试与双语文档。已实现和计划中的扩展边界见[插件体系](plugins_zh.md)。

### 单机任务的执行策略

Flight `DoExchange` 的 `OperatorRequest` 在 Job YAML 之外接收 `execution_policy_yaml` 和 `retry_aware`。Worker 请求拒绝这些 Job 级字段。结果从携带 execution ID 的 `execution` 消息开始；重试前的 `attempt_failed` 要求接收方清除暂定结果和端口状态。`complete` 后仍须验证 Flight 正常结束。断开或关闭结果流会取消执行。参见[执行策略](execution-policy_zh.md)。

## 当前调用身份的能力查询

空请求体的 `dacp.capabilities` action 返回 `service`（`job_execute`、`job_cancel`、`result_stream`）及 `permissions`（`catalog_read`、`item_metadata`、`item_read`、`job_submit`）。元数据匿名可查，提交权限按当前凭据计算。结果仅用于提示和规划，实际调用仍授权；不保证某个具体 Job 的算子、环境和容量可用。节点与 Union 提供同一查询。

Python：`Source.capabilities("dacp://host:18861", token=token)`；Scala：`Source.capabilities("dacp://host:18861", TlsConfig(tokenFile=Some(tokenPath)))`。凭据不进入返回值。

DACP 提供远程 Item 访问及 Job 提交。服务内嵌本地 XStream 引擎，Union 负责自动成员放置。参见[执行职责](https://github.com/rdcn-link/xstream-codex/blob/main/docs/execution-targets_zh.md)。
