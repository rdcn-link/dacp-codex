# DACP 协议规范

[English](protocol-specification.md) · [文档目录](README_zh.md)

**状态** · 基于当前实现的审阅草案 · 2026 年 12 月 21 日

DACP（Data Access and Collaboration Protocol，数据访问与协作协议）提供数据集发现、按指定视图读取 Item、向数据节点提交远程 Job，以及通过 Union 执行分布式 Job 的能力。本文定义客户端与服务端的 Arrow Flight 交互和 Union 与成员节点的交互，包括请求编码、访问授权、流完成条件和失败处理。

## 1. 约定与角色

大写关键词 **MUST**（必须）、**MUST NOT**（不得）、**SHOULD**（应当）和 **MAY**（可以）采用 BCP 14 的含义。示例使用保留域名和示意性标识符。术语与编码参考见第 11 节。

| 角色 | 职责 |
| --- | --- |
| 客户端 | 连接到一个 DACP 服务端点，发现、读取数据或提交 Job |
| 数据节点 | 发布目录并提供 Item 内容。使用内嵌的 XStream 引擎运行 Job 或分配给本节点的子 Job |
| Union | 发布合并目录，解析并授权数据源，规划成员上的执行位置，协调执行并转发客户端结果 |
| 成员 | 在与 Union 建立认证关系后运行分配的子 Job 或提供数据。Union 也可以作为另一 Union 的成员 |

DACP 在 TLS 上运行 Arrow Flight。Flight 路径描述符由有序的字符串组件构成。Flight 命令描述符、Ticket、Action 请求体及响应体按各操作指定的字节格式编码。JSON 使用 UTF-8。Item 读取与 Union 操作使用不同的 Ticket 编码。Union 将第一个非空白字节为 `{` 的 Ticket 按 JSON 分派，普通 Item Ticket 使用 protobuf。 [Arrow Flight RPC](https://arrow.apache.org/docs/format/Flight.html)

## 2. 寻址与身份

DACP 服务端点写作 `dacp://host[:port]`，默认端口为 `8815`。数据集 URI 在端点后追加发布名称，Item URI 再追加逻辑路径，例如 `dacp://node.example:8815/weather/observations.csv`。Item 路径以 `/` 开头，基于数据集的逻辑命名空间。根路径 `/` 表示隐式文件夹。Item 路径不得有空组件、`.`、`..`、反斜线或控制字符。DACP URI 不得包含用户信息、查询参数或片段。客户端必须在描述符和 Ticket 中使用逻辑路径。存储文件名和后端数据库键在协议中没有含义。

客户端必须验证服务端证书链以及端点域名或 IP 地址。普通客户端通过 Flight/gRPC 元数据 `authorization: Bearer <token>` 提供需要授权的操作所用的访问令牌。公开操作允许省略令牌。请求提供了无效凭证时，即使操作公开也会失败。令牌不得放入 URI 或 Job 定义。 [认证与授权](security_zh.md)

Union 调用成员控制接口时使用双向 TLS 和节点签发的服务凭证。凭证绑定 Union ID 和其客户端证书指纹。节点间结果流按已接收计划中的具体执行实例、生产者、输出端口和消费者证书进行授权。Ticket 标识资源或流，本身不授予额外权限。 [Union 服务凭证](union_zh.md)

## 3. 数据集与 Item

| 对象 | 公开约定 |
| --- | --- |
| 数据集 | `name` 是服务范围内的发布名称，`uri` 是公开地址。`description` 在 protobuf 中是一个字符串，内部序列化了 JSON 对象。发布者须在该对象中提供非空字符串 `title` 和字符串 `description` |
| Item | `path`、`kind`（`data` 或 `folder`）、`format` 以及有序的 `views` 列表描述一个逻辑对象。视图名称标识这个对象的一种可读取表现形式 |
| 可选 Item 元数据 | 创建和修改时间为 Unix 纪元毫秒。大小单位为字节。存在记录数时，它是精确值。缺失表示未知或不适用。`arrow_schema` 存在时为序列化的 Arrow IPC Schema 消息 |
| 目录 | `datasets` 是公开目录快照。`complete` 和 `unavailable_sources` 用于判断所有数据源是否均已纳入 |

Union 为成员身份和成员侧数据集名称的组合分配持久的公开名称，例如 `ds-k7m2-9wqr`。客户端访问 Union 时必须使用该 Union 的端点及其发布的数据集名称。公开目录保留原始描述字符串，省略内部成员路由。已删除的公开名称停止使用。成员暂时无法观测时保留其名称。客户端不得根据一份不完整目录认定其中未出现的数据集已删除。 [Union 命名空间与目录](union-proxy_zh.md)

### 3.1 发现与元数据 RPC

下表中的 `D` 是发布的数据集名称，`P` 是完整的逻辑 Item 路径。即便 `P` 含有斜线，它也只占 Flight 描述符的一个字符串组件。所有 protobuf 类型位于 `dacp.protocol` 命名空间。

| Flight 操作 | 请求 | 成功响应 |
| --- | --- | --- |
| `DoAction` | `dacp.catalog`，空请求体 | 一条 `Directory` protobuf 结果。不完整快照标为 `complete=false` |
| `ListFlights` | 空条件表达式 | 每个数据集对应一个 `FlightInfo`，其 `app_metadata` 内为 `DataSet` protobuf。目录不完整时返回 `UNAVAILABLE` |
| `GetFlightInfo` | `["datasets", D]` | `app_metadata` 内为包含该数据集 Item 列表的 `DataSet` |
| `GetFlightInfo` | `["datasets", D, "list", P]` | `app_metadata` 内为包含文件夹 `P` 下直接子项的 `DataSet`。以 `/` 表示根目录 |
| `GetFlightInfo` | `["datasets", D, P]` | `app_metadata` 内为 `Item`，并返回 Flight Schema 和用于第一个已声明视图的端点 Ticket。要求 Item 具有可读视图 |
| `GetFlightInfo` | `["datasets", D, "count", P]` | `app_metadata` 内为 `Item`，可用时携带 `record_count`。此操作要求内容读取权限 |

通过列表操作发现没有可读视图的文件夹。客户端需要某种具体表现形式时，必须检查声明的视图列表，并在 Item Ticket 中显式填写该视图名称。`DoGet` 返回的流 Schema 描述本次请求的视图和选择条件。

### 3.2 数据集发布与调用方能力

通过已验证的 TLS 访问时，目录、Item 列表和元数据公开。每个数据集的描述可以包含 `publication` 对象。其策略适用于所有 Item 和视图，包括扫描、计数、预览、远程提交的 Job 等操作触发的读取。

| `publication.policy` | 普通远程内容访问 |
| --- | --- |
| `public` | 允许匿名读取 |
| `private` | 拒绝访问。未设置策略时采用此默认值 |
| `embargoed` | 在 `public_at` 前拒绝访问。该字段为带偏移量的 ISO 8601 时间点，按服务端时钟在此时刻开始允许匿名读取 |

无效的发布策略按拒绝处理。reader 或 runner 令牌不能绕过发布策略。节点信任已认证的 Union 服务。Union 必须在为普通调用方代理读取或授权 Job 数据源前检查源数据集的发布策略。仅访问元数据的结构推导受推导权限约束。需要读取内容的推导还须满足内容读取授权。 [数据集发布策略](dataset-publication_zh.md)

`DoAction("dacp.capabilities", empty)` 返回一个 JSON 对象，包含 `service`（`job_execute`、`job_cancel`、`result_stream`）、`permissions`（`catalog_read`、`item_metadata`、`item_read`、`job_submit`），以及资源和执行器信息。这些字段提供能力提示。实际请求仍需进行授权、执行位置选择、算子解析和容量检查。

## 4. 读取 Item 内容

调用 `DoGet`，其 Ticket 内容使用序列化的 protobuf `Ticket`。将 `dataset` 设为 `D`、`item` 设为 `P`、`view` 设为服务端支持且已声明的视图。最多附加 `scan` 和 `selection_json` 两者之一。服务端在提供流之前验证命名空间、内容发布策略和视图。响应由 Arrow Schema 信息和后续 Arrow 批次组成。只有在收到 Flight 正常流结束后，客户端才可确认完整读取成功。

| 视图 | 含义 |
| --- | --- |
| `bytes` | 可空的 Arrow Binary 字段 `data` 携带有序二进制数据块。按行及批次顺序拼接字段值。切块边界无应用语义 |
| `records` | 返回所选逻辑列的 Arrow 记录批次。按流中的 Arrow Schema 解释 |
| `items` | Item 引用的结构化流。Arrow UTF-8 列包括 `uri`、`name`、`kind`、`format`、`views` 和 `metadata`。`views` 为 JSON 数组字符串，未知时为 null。`metadata` 为 JSON 对象字符串。读取某个引用所指向的内容时须单独打开并授权 |
| 插件视图 | 视图约定定义的 Arrow Schema 和批次。可选的 `selection_json` 为 UTF-8 JSON 对象，由视图实现验证。客户端必须理解视图的 Schema 和选择规则才能解释数据 |

已注册的结构化视图采用 Arrow Schema 元数据键 `xstream.view`、`xstream.view.version`（当前为 `1`）和 `xstream.descriptor`（JSON 对象字符串）。`items` 的描述符可以在 `cardinality` 中声明 `one` 或 `many`。视图选择 JSON 和描述符 JSON 各自限制为 1 MiB。

Item 的种类与所提供的视图相互独立。例如 ZIP 根项可以是 `kind=folder`、`format=zip`，并显式声明 `bytes` 视图以返回 ZIP 归档原文。子路径按各自的视图呈现归档内容。声明了 `items` 视图的文件夹可以输出 Item 引用。客户端不得因文件夹存在就假定它支持 `records`。`selection_json` 用于已注册的结构化视图。`bytes` 和 `records` 拒绝该字段。

### 4.1 记录扫描

protobuf `Scan` 只适用于 `records`。它携带可选的 `predicate`、`projection` 和非负的 `limit`。执行顺序为过滤、投影、限制。省略投影时选择全部列。提供投影时必须使用非空、唯一且区分大小写的列名列表，其顺序决定结果列顺序。限制为零时仍返回所选 Schema。独立的 Item 计数描述整个 Item。

| 谓词 `op` | 字段 |
| --- | --- |
| `and`、`or` | 至少两个 `children` |
| `not` | 一个子谓词 |
| `eq`、`ne`、`lt`、`le`、`gt`、`ge` | `column` 和 `values` 中一个有类型的字面量 |
| `in` | `column` 和至多 10,000 个有类型的字面量 |
| `is_null`、`is_not_null` | `column` |

字面量包括 `type` 和文本 `value`。支持 `integer`、`decimal`、`float`、`string`、`boolean`、`date`、`datetime` 和 `timestamp`。服务端按 Arrow 列类型绑定值。例如 `integer` 可用 `"42"`，`boolean` 可用 `"true"`，`timestamp` 可用 `"2026-12-21T08:00:00Z"`。与 null 的比较结果为未知。过滤采用三值逻辑并保留结果为真的行。谓词解码器最多允许 1,024 个节点，根节点深度从零起算，最大深度为 32。原始 SQL 不属于扫描请求的线上格式。 [记录扫描](records-scans_zh.md)

## 5. Job 提交与结构推导

提交的 XStream Job 采用 YAML，定义步骤构成的有向无环图。Job 包含 `name` 和 1 至 64 个步骤。每步声明 `id`、`operator` 和 `inputs` 映射，数据源步骤的映射为空。`inputs` 通过 `step[:port]` 引用上游，省略端口时使用 `result`。每个已连接的输出端口只有一个消费者。外部数据通过 `item_source@1.0` 接入，配置 `params.uri` 和可选的 `params.view`。`context:/D/P` URI 在接收服务的目录上下文中解析。客户端在提交前解析 Job 变量。远程服务接受已公开发布且带版本的算子，拒绝内联算子、本地包引用和 Job 顶层算子定义。可选的 `client_sink@1.0` 步骤通过 `inputs` 将结果标签映射到上游输出，以此选择返回给调用方的流。一个 Job 最多包含一个此类步骤。Job 格式没有顶层 `outputs` 属性。Job 成功不会自动发布数据集。 [Job 提交指南](jobs_zh.md)

| Flight Action | 请求与响应 |
| --- | --- |
| `dacp.infer` | 一个 JSON 请求，恰好包含 `operator`、`inputs` 和 `params`。`operator` 是公开版本算子引用，`inputs` 将端口名映射到流描述符，`params` 为对象。结果包含 `outputs` 映射和 `diagnostics` 数组 |
| `dacp.infer_job` | 只包含字符串字段 `job_yaml` 的 JSON 对象。结果包含记录各步骤推导结果的 `steps` 映射和记录所选结果描述符的 `outputs` 映射 |

两个推导 Action 均要求 `job:execute`，请求和响应各自限制为 1 MiB。流描述符包含字符串数组 `representations` 和 `formats`、`certainty`（`known` 或 `unknown`），以及可选的 `schema`（base64 编码的 Arrow IPC Schema 消息）、`structure` 和 `sample`。已知的 `records` 描述符携带其 Schema。每条诊断包括 `severity`（`warning` 或 `error`）、`code` 和 `message`。本次推导结果不会固定可变端口在以后运行中的实际表现形式。

### 5.1 标准 Job 交换

调用 `DoExchange`，命令描述符携带最多 1 MiB 的 protobuf `OperatorRequest`，设置请求 oneof 中的 `job_yaml`。可选的 `execution_policy_yaml` 携带 UTF-8 YAML 字节。只有当接收方可以在一次尝试失败后丢弃部分结果、重置端口状态时，才可设置 `retry_aware=true`。普通 Job 的客户端必须半关闭写入侧，不上传任何输入批次。节点和 Union 均向拥有 `job:execute` 权限的调用方提供此交换。

独立节点收到带非空执行策略映射的 Job 时，所有步骤必须在该节点执行。未提供非空映射时，可通过节点的 Worker 交换使用显式配置的对等节点目标。读取远程 Item 本身不会将下游步骤下推到该服务端。Union 可以在成员之间选择执行位置。其客户端可以通过受权限保护的 `dacp.nodes` Action 获取形如 `nd-xxxx-xxxx` 的逻辑 ID，以此设定执行位置。公开 Union Job 不得以成员网络地址指定执行位置。

## 6. 执行流编码

执行流采用可空的 Arrow Binary 字段 `data`，每个批次承载一个非空二进制帧。此封装适用于 Job 交换、Union 结果、成员输出流及 Worker 交换。帧布局如下。

```text
+----------------------+----------------------+----------------------+-----------------+
| 头部长度（int32）    | 载荷长度（int32）    | UTF-8 JSON 头部      | 载荷字节        |
+----------------------+----------------------+----------------------+-----------------+
```

整数为有符号大端序。头部长度为 1–65,536 字节，载荷长度为 0–8,388,608 字节。头部对象包含 `type` 和 `port`。Job 级控制帧的端口为空字符串。接收方必须按声明的字节长度解析帧。

| `type` | 含义 |
| --- | --- |
| `execution` | 标准 Job 交换的首个控制帧，携带 `execution_id`。该标识符用于关联本次运行与观测信息，收到它还不足以确认成功 |
| `start` | 打开一个命名端口，提供 `representation`、`format` 以及可选的 `structure` 和 base64 编码的 Arrow IPC `schema`。帧可附带 Arrow IPC 字典前导数据 |
| `data` | 已打开端口的数据。`bytes` 携带原始数据块。基于 Arrow 的批次载荷采用 Arrow IPC，按本端口的表现形式和 Schema 解析 |
| `end` | 结束本次尝试中的一个端口 |
| `attempt_failed` | 当前尝试失败，将开始重试。接收方丢弃该次尝试的暂定输出，清除所有端口状态，再接收下一次尝试的帧。通知关联尝试 ID 与重试次数 |
| `complete` | 执行及结果发送成功完成。之后必须收到正常的 Flight 流结束 |

多个端口的帧可以交错。接收方必须分别维护端口状态，拒绝在 `start` 前或 `end` 后抵达的数据，将流截断、RPC 失败和取消视为失败。收到 `attempt_failed` 后，该次尝试中的 `end` 同样失效。异步 Union 结果接口通过 Ticket 标识 Job，可省去首个 `execution` 帧。结果流成功前关闭会取消执行。 [Arrow IPC 规范](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc) · [执行策略](execution-policy_zh.md)

## 7. Union 公开控制与结果

下表操作均要求调用方通过认证。状态、取消、事件和结果要求 `job:manage:self` 权限，并限制为 Job 的提交身份。提交需要 `job:execute`。Union 控制 Action 的请求体、响应体和 JSON Ticket 均为 UTF-8 JSON 对象，大小限制为 1 MiB。

| 请求 | 请求体或 Ticket | 响应 |
| --- | --- | --- |
| `DoAction dacp.union.submit` | `{"job_yaml":"…"}`，可附加字符串 `execution_policy_yaml` | 一个包含 `job_id` 和 `state` 的状态对象 |
| `DoAction dacp.union.job_status` | `{"job_id":"…"}` | 一个当前状态对象 |
| `DoAction dacp.union.cancel_job` | `{"job_id":"…"}` | 发出取消请求后的状态对象 |
| `DoGet` 事件 | `{"type":"dacp.union.events","job_id":"…","after":0}` | Arrow 可空 Binary 字段 `event`，每个批次携带一个 JSON 事件 |
| `DoGet` 结果 | `{"type":"dacp.union.results","job_id":"…"}`，可附加布尔字段 `retry_aware` | 第 6 节定义的执行帧。实时结果流只允许一个消费者 |

状态可包含步骤状态、尝试 ID、准备耗时、执行耗时及结构化的 `failure`。终态包括 `succeeded`、`failed`、`cancelled` 和 `expired`。事件序号在同一 Job 内单调递增。首次订阅时 `after` 设为零，重连时设为最近收到的 `sequence`。游标早于保留窗口时会收到包含当前 `snapshot` 的 `gap` 事件。客户端用快照替换本地状态，再从该事件序号继续。仅断开事件流不会取消 Job。Job 状态和历史不提供实时结果流的重放。

## 8. 成员交换与完成

Union 将通过准入检查的 Job 规划为成员子 Job，先准备所有参与成员的运行环境，再发送开始请求。当成员仍在预留配额、解析算子或准备运行环境时，`prepare` 的响应可以为 `preparing`。Union 等待所有成员进入 `prepared`。成员从 `start` 开始计执行期限。Union 环境准备有独立的超时限制，准备时长不计入 Job 执行预算。客户端的 RPC 时限独立计算。

| 成员 Action（前缀为 `dacp.union.`） | JSON 请求字段 | 作用 |
| --- | --- | --- |
| `membership`、`node_status` | `union_id` | 验证成员关系，或返回成员状态与容量 |
| `planning_profile` | `union_id`、`operators` | 返回所列算子引用的规划元数据 |
| `prepare` | `job_yaml` | 提交成员子 Job 定义并返回状态 |
| `start`、`execution_status` | `execution_id` | 启动已准备的尝试，或查询尝试当前状态 |
| `cancel_execution` | `execution_id` | 取消本次尝试并等待清理 |
| `complete_execution` | `execution_id` | 授权提交已暂存的 Sink 效果 |
| `release_checkpoints` | `union_id`、`checkpoint_run_id` | 关联工作停止后，释放属于调用 Union 的检查点 |

成员子 Job 采用 YAML，包含 `name`、`union_id`、`execution_id` 和 `steps`，以及适用的超时、资源、检查点配置。本地连线使用上游输出引用。跨成员连线携带 `origin`、`producer_identity`、`task`（上游步骤 ID）和 `port`。生产者通过 `output_routes[port].consumer_identity` 声明允许的证书。消费者通过 JSON `DoGet` Ticket `{"type":"dacp.union.output","execution_id":"…","task":"…","port":"…"}` 读取帧。成员流由生产者直达消费者，最终结果由 Union 转发。代理跳转检查循环，最多八跳。完整的子 Job 路由与成员配置见 [Union 成员约定](union_zh.md)。

独立的节点 Worker 交换采用 protobuf `OperatorRequest` 的 `task_yaml` 选项。UTF-8 YAML 字段包括 `id`、`operator`、`params`、`ports`、`sources`，可附加 `parent_execution_id`、`title` 和 `description`。它接受获授权的公开版本算子请求，并验证数据源出处。在任何 `data` 帧前发送所有输入的 `start` 帧。每个输入在请求流关闭前发送 `end`。Worker 请求不得包含 Job 策略和重试感知标记。

```mermaid
sequenceDiagram
    participant C as 客户端
    participant U as Union
    participant A as 成员 A
    participant B as 成员 B
    rect rgb(219, 234, 254)
        Note over C,B: 提交与节点准备
        C->>U: 提交 Job
        U->>A: prepare
        U->>B: prepare
        A-->>U: prepared
        B-->>U: prepared
    end
    rect rgb(209, 250, 229)
        Note over C,B: 启动与成员间传输
        U->>A: start
        U->>B: start
        B->>A: DoGet 读取上游输出
        A-->>B: 流式传输批次
    end
    rect rgb(237, 233, 254)
        Note over C,B: 传输暂定结果
        C->>U: 打开结果流
        B-->>U: 流式传输最终输出
        U-->>C: 暂定输出
    end
    rect rgb(254, 243, 199)
        Note over C,B: 提交结果与确认完成
        U->>A: complete_execution
        U->>B: complete_execution
        U-->>C: complete 和 Flight 正常结束
    end
```

## 9. 重试、状态与生命周期

默认增量执行和传输，自动重试次数为零。策略字段 `max_retries` 允许 0 至 10。启用重试时，客户端必须声明支持失败尝试处理。遇到可重试的故障，服务端停止旧尝试、丢弃暂存的 Sink 效果，然后才发起下一次尝试。当产出检查点的工作和已存结果仍然有效时，同一次执行可以复用显式输出检查点。未覆盖的工作在剩余执行预算内重新计算。

成功完成前，Union 等待所有参与方准备提交且最终输出流已结束，再授权 Sink 提交。一旦开始提交便禁止自动重试。多个 Sink 的提交不构成分布式原子事务。对外发布结果或其他效果的算子和应用须考虑结果不确定的情形。服务端历史可以保留脚本和状态，重启后不恢复实时结果流。 [执行与检查点策略](execution-policy_zh.md) · [执行历史](execution-history_zh.md)

以 Flight 状态作为传输结果的主要判断依据。常见状态码包括凭证无效时的 `UNAUTHENTICATED`、操作被拒时的 `UNAUTHORIZED`、资源不存在时的 `NOT_FOUND`、请求不合规时的 `INVALID_ARGUMENT`、`ListFlights` 目录不完整时的 `UNAVAILABLE`。重复领取 Union 结果时返回 `ALREADY_EXISTS`。执行失败可以表现为 Flight 错误或 Job 终态，取决于所用操作。包含已完成步骤的状态快照、最后一个批次或某个端口的 `end` 均不能替代 `complete` 和 Flight 正常结束。客户端应保留响应中提供的请求、Job 和执行标识符，以供诊断。

## 10. 最小互操作示例

客户端通过已验证的 TLS 连接 `dacp://node.example:8815`，调用 `dacp.catalog`，再列出 `["datasets", "weather", "list", "/"]`。读取公开且声明 `bytes` 视图的 ZIP 根项时，可发送如下 Item 读取请求。下方为 **protobuf 文本表示**，实际 Ticket 使用二进制 protobuf。

```text
dataset: "weather"
item: "/observations.zip"
view: "bytes"
```

要通过 Job 接收同一个逻辑视图，将以下 YAML 放入 `OperatorRequest.job_yaml`。提交目标须能访问对应的数据集、Item 和两个公开算子。

```yaml
name: retrieve-observations-zip
steps:
  - id: read_archive
    operator: item_source@1.0
    inputs: {}
    params:
      uri: context:/weather/observations.zip
      view: bytes
  - id: return_archive
    operator: client_sink@1.0
    inputs:
      archive: read_archive:result
```

调用方使用 runner 令牌认证，半关闭写入侧，消费 `archive` 端口，收到 `complete` 且 Flight 正常结束后再发布取得的字节内容。提交给 Union 时，context URI 中使用其公开数据集名称。

## 11. 参考资料与适用范围

- [DACP protobuf 消息定义](https://github.com/rdcn-link/dacp-codex/blob/d68a4e518ce92b4ffa0008cbcabc54afbc480349/proto/dacp.proto)
- [Apache Arrow Flight RPC](https://arrow.apache.org/docs/format/Flight.html) 与 [Arrow IPC](https://arrow.apache.org/docs/format/Columnar.html#serialization-and-interprocess-communication-ipc)
- BCP 14 要求用语。 [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119) 与 [RFC 8174](https://www.rfc-editor.org/rfc/rfc8174)
- 可选的 HTTPS S3 服务采用独立的 SigV4 交互，沿用相同的数据集发布策略。 [兼容 S3 的访问方式](s3-service_zh.md)
- 算子仓库、只读 Web 看板和服务管理提供各自的接口。 [协议概览](protocol_zh.md) 与 [DACP 技术参考](reference_zh.md)
