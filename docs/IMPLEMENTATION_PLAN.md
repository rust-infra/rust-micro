# `rust-micro` 实施计划：架构设计与 `go-micro` v5 协议对齐方案

> 本文是项目的**计划与决策记录**（plan of record）。代码规范见 [`CODE_STYLE.md`](./CODE_STYLE.md)，
> 架构与线级协议契约见 [`ARCHITECTURE.md`](./ARCHITECTURE.md)，完成度见 [`STATUS.md`](./STATUS.md)。
>
> [!IMPORTANT]
> **v0.1 Alpha 验收口径**
>
> 本计划保留完整方向，但 v0.1 Alpha 仅验收已实现功能的正确性、可复现测试和文档诚实度。未实现驱动及生产硬化明确列入 §5 的 v0.2 Roadmap；状态和真实验证结果以 [`STATUS.md`](./STATUS.md) 为准。

构建说明：本机无网络，`.cargo/config.toml`（**已 gitignore**，模板见 [`.cargo/config.toml.example`](../.cargo/config.toml.example)）把 crates.io 替换为 `.vendor` 目录源，`scripts/vendor.sh` 可重建。联网机器克隆后不带该配置，cargo 正常走 crates.io；各驱动与里程碑的完成度以 [`STATUS.md`](./STATUS.md) 为准。

> [!IMPORTANT]
> **核心准则**：实现范围内遵守 `github.com/micro/go-micro` v5 的协议与数据模型，并通过真实 Go <-> Rust 测试逐项证明兼容性。v0.1 不宣称全模块、全驱动或全协议覆盖。

---

## 1. 已对齐的核心架构决策

| 编号 | 决策维度 | 已确认方案 |
| :--- | :--- | :--- |
| **D1** | **跨语言协议定位** | 已实现路径遵守 `go-micro` v5 wire 格式；兼容性以每条互通测试和其文档边界为准 |
| **D2** | **框架模块范围** | v0.1 Alpha 交付当前实现的核心模块；未实现项保留在 v0.2 Roadmap，不宣称全量 19 模块 |
| **D3** | **CLI 与运行时装配** | 运行时 `cmd` 支持 `--registry` / `MICRO_*` 配置；交付一个 `micro` binary，按 Cargo feature 编译插件 |
| **D4** | **RPC 服务定义方式** | **双模支持**：`micro-build`（`.proto` 编译生成强类型桩代码）+ `#[rust_micro::handler]` 过程宏（纯 Rust `struct` + `serde` 零 proto 开发并自动导出 Endpoint Schema） |
| **D5** | **插件后端范围** | v0.1 包含当前实现的内置与 feature-gated 驱动；缺失驱动和可靠性增强见 §5 Roadmap |
| **D6** | **Workspace 拓扑** | 分层多 Crate + 顶层门面：`rust-micro` + `micro-core` + `micro-macros` + `micro-build` + `micro-plugins` + `micro-cli` |
| **D7** | **上下文、Router 与中间件** | 显式 `Context`（携带 `Metadata` / `Deadline` / `Account` 及进程内类型化 `Extensions`，宏支持省略 `Context` 的简写）+ 可选 unary/pub-sub `server::Router` 扩展 + 原生四类 Wrapper + `tower::Layer` 双向桥接 |
| **D8** | **Web 与 API 网关** | `web::Service` 原生支持挂载 `axum::Router` / `tower` HTTP 服务；`api` 模块完整实现 `rpc` / `proxy` / `event` / `api` 四种网关处理器模式，`POST /api` 通过 `Micro-Service` / `Micro-Endpoint` header 路由并支持 JSON / protobuf |
| **D9** | **一致性验收体系** | `tests/go-interop`、`tests/proto-interop` 和 `tests/plugin-interop` 按 README 中列出的对端、叶子用例和 adapter 边界验收 |
| **D10** | **编译器与依赖策略** | 使用稳定版 Rust Edition 2024；网络与存储优先采用纯 Rust 异步生态 |
| **D11** | **代码风格与可观测性** | 严格遵循地道 Rust API 规范、`rustfmt.toml` + `[workspace.lints]`（`clippy -D warnings`、`forbid(unsafe_code)`），全框架统一引入 **`tokio` `tracing`** 作为结构化日志与 Span 追踪底座 |

---

## 2. Cargo Workspace 拓扑与模块映射

```mermaid
flowchart TD
    Facade["rust-micro (顶层门面 Crate / Re-exports & Feature Flags)"]
    Core["crates/micro-core (核心模块 Traits 与当前内置驱动)"]
    Macros["crates/micro-macros (#[handler] / #[service] 过程宏)"]
    Build["crates/micro-build (.proto 编译期代码生成器)"]
    Plugins["crates/micro-plugins (gRPC / Etcd / Consul / NATS / Redis / MQ / SQL)"]
    Cli["crates/micro-cli (micro 命令行工具)"]
    Interop["tests/go-interop (官方 Go go-micro/v5 双向对拍测试套件)"]

    Facade --> Core
    Facade --> Macros
    Facade -. "Cargo features 按需启用" .-> Plugins
    Plugins --> Core
    Build --> Core
    Cli --> Facade
    Interop --> Facade
```

### 目录结构规划（目标布局；实际文件以仓库为准）

```text
rust-micro/
├── Cargo.toml                  # Workspace 根配置 + rust-micro 顶层门面包
├── src/lib.rs                  # 1:1 对齐 go-micro 导出路径 (rust_micro::registry 等)
├── crates/
│   ├── micro-core/             # 19 个核心模块抽象与零依赖默认实现
│   │   └── src/
│   │       ├── api/            # API 网关请求/响应转换与 rpc/proxy/event/api 路由模式
│   │       ├── auth/           # Account/Token/Rule 抽象 + noop / jwt 内置实现
│   │       ├── broker/         # Pub/Sub 抽象 + http / memory 内置实现
│   │       ├── cache/          # 缓存抽象 + memory / store-backed 实现
│   │       ├── client/         # RPC Client、重试、连接池、Stream、CallWrapper
│   │       ├── cmd/            # CLI Flag & MICRO_* 环境变量解析与动态插件注册表
│   │       ├── codec/          # Message 帧与 json/proto/bytes/grpc 编解码（Go net/rpc jsonrpc/protorpc 不在范围内）
│   │       ├── config/         # 多源动态合并配置 (file/env/flag/memory) + 热重载 Watcher
│   │       ├── debug/          # Debug.Health / Stats / Trace / Log / MessageBus 内置端点与 trace ring buffer
│   │       ├── errors/         # 兼容 go-micro 的结构化 JSON 错误 (id/code/detail/status)
│   │       ├── events/         # 持久化事件流 Publish/Consume + memory/file 实现
│   │       ├── logger/         # 对齐 go-micro Logger 分级接口并桥接 Rust tracing
│   │       ├── metadata/       # 大小写规范化的请求头键值映射与 Context 载体
│   │       ├── registry/       # 服务注册/发现/Watcher + mdns / memory 内置实现
│   │       ├── selector/       # 客户端负载均衡 (Random / RoundRobin / Filter)
│   │       ├── server/         # RPC Server、路由表、订阅分发、TTL 心跳、HandlerWrapper
│   │       ├── service/        # Service 生命周期管理 + service::Group 模块化单体支持
│   │       ├── store/          # KV 状态存储 (Prefix/Suffix/Expiry) + memory / file 实现
│   │       ├── transport/      # 双向字节流 Socket 抽象 + http / memory 内置实现
│   │       └── web/            # Axum / Tower HTTP 服务容器与注册中心生命周期绑定
│   ├── micro-macros/           # #[rust_micro::handler] 属性宏与 Endpoint Schema 自动提取
│   ├── micro-build/            # prost-build + vendored protoc 的 .proto 客户端/服务端生成
│   ├── micro-plugins/          # 外部基础设施驱动 (按 feature 隔离编译)
│   │   └── src/
│   │       ├── grpc/           # gRPC Transport / Server / Client (基于 tonic/h2)
│   │       ├── registry/       # etcd, consul, nats
│   │       ├── broker/         # nats, redis, rabbitmq (lapin), kafka (krafka)
│   │       ├── store/          # redis, postgres, mysql, sqlite (基于 sqlx)
│   │       └── config/         # etcd, consul 动态配置源
│   └── micro-cli/              # `micro` 可执行工具
├── tests/
│   └── go-interop/             # Go 1.25 + go-micro/v5 跨语言自动化对拍程序与集成测试
└── docker-compose.yml          # Etcd / Consul / NATS / Redis / RabbitMQ / Kafka / PG / MySQL
```

---

## 3. `go-micro` v5 线级互通协议规范（关键兼容点）

为了确保 Go 服务与 Rust 服务无缝互通，以下 5 处线级细节必须严格对齐：

### 3.1 RPC Transport Headers 与 Content-Type 路由
在默认 `http` transport（`mucp` 协议）通信中，`transport::Message` 的 `Header` 与 HTTP Header 双向映射：
- **核心路由头**：
  - `Micro-Service`：目标微服务名（映射 `codec::Message.target`）
  - `Micro-Method` / `Micro-Endpoint`：目标方法名，格式为 `StructName.MethodName`（如 `Greeter.Hello`）
  - `Micro-Id`：请求唯一相关性 ID（用于多路复用与流式帧匹配）
  - `Micro-Error`：服务端异常摘要信息
  - `Micro-Stream` / `Micro-Topic`：流式会话标识与异步广播主题标识
  - 自定义 `Context` `Metadata` 键值对原样透传为 HTTP/Transport Header。
- **Content-Type 到 Codec 的精确映射**：
  - `application/protobuf` -> `proto`
  - `application/json` -> `json`
  - `application/octet-stream` -> `bytes`
  - `application/grpc` / `application/grpc+proto` / `application/grpc+json` -> gRPC transport
  - `.proto` 生成的服务端/客户端按请求 `Content-Type` 选择 protobuf 或 proto3 JSON（等价 go-micro JSON codec 的 `protojson` 路径），描述符由 `micro-build` 生成并嵌入；服务端缺省 `Content-Type` 保持 protobuf。
  - Go `net/rpc` 的 `application/json-rpc` / `application/proto-rpc` codec 明确不在适配范围内。

### 3.2 结构化错误契约 (`errors::Error`)
`go-micro` 跨网络边界传递的错误均为统一 JSON 字符串，Rust 侧 `micro_core::errors::Error` 序列化格式严格对齐：
```json
{
  "id": "go.micro.server",
  "code": 500,
  "detail": "handler error message",
  "status": "Internal Server Error"
}
```
同时实现 `std::error::Error` 并内置 `bad_request` (400)、`unauthorized` (401)、`forbidden` (403)、`not_found` (404)、`method_not_allowed` (405)、`timeout` (408)、`conflict` (409)、`internal_server_error` (500) 构造器与 `Error::parse(raw)` 容错解析。

### 3.3 `registry::Service` JSON Schema 与各注册中心存储规范
1. **统一服务元数据结构**：
   `Service { name, version, metadata, endpoints: Vec<Endpoint>, nodes: Vec<Node> }`，其中 `Node.metadata` 自动写入 `transport`、`broker`、`server`、`registry`、`protocol`；与 Go 一致，`server` 和 `protocol` 都是 `"mucp"`，供对端 Client 自动感知协议。
2. **mDNS 零配置互通规范（极其关键）**：
   `go-micro` 的 mDNS 插件并不是直接存明文键值对，而是将 `mdnsTxt { service, version, endpoints, metadata }`：
   - **Step 1**: 序列化为 JSON 字节流；
   - **Step 2**: 使用 **zlib** 压缩；
   - **Step 3**: 编码为小写 **Hex 十六进制字符串**；
   - **Step 4**: 按每段最大 **255 字节**切片写入 DNS-SD TXT 记录，并在默认域（`micro` / `_services`）广播 SRV + TXT 记录。
   Rust 侧使用 `flate2` (zlib) + `hex` + `mdns-sd` 严格执行相同编解码流水线，确保本机启动即与 Go 服务互相发现；`ListServices` 与 Go 一样按服务名称去重返回。
3. **Etcd & Consul 存储规范**：
   - **Etcd**：默认路径前缀 `/micro/registry/{service_name_escaped}/{node_id}`，每个 node 写入一条 Go 兼容 JSON 记录，使用 Lease TTL，并在重复注册时复用 lease 与 KeepAliveOnce；未变更的 node 按 Go 的 hash 规则跳过写入。watcher 使用原生 Watch。后台持续续约仍留待 v0.2。
   - **Consul**：对接 `/v1/agent/service/register` 与 `/v1/health/service/{name}`，将 `version`、序列化后的 `endpoints` 与 `metadata` 按 `go-micro` 标签/Meta 编码规范写入；重复注册按 Go 的 service hash 复用并在 TTL 场景调用 PassTTL，`ListServices` 按 Go 只返回名称，watch-all 用 catalog blocking query 动态维护各服务的 health blocking query。

### 3.4 内置调试端点 (`Debug.*`)
每个 `Server` 启动时挂载内置调试处理器：
- `Debug.Health`：返回 `status=ok`，支持 JSON 与 Protobuf。
- `Debug.Stats`：Protobuf 返回 Go `StatsResponse` 的 timestamp/started/uptime/memory/threads/gc/requests/errors 字段。memory/threads/gc 是 Go runtime 专有指标，明确不适配；requests/errors 也固定为 0，因为 Go 只在内部 `HandlerStats` wrapper 安装时计数，默认服务不安装。JSON 分支保留服务、节点、uptime、endpoint 列表、transport 和 log level。
- `Debug.Trace`：Protobuf 返回 Go `TraceResponse`/`Span`，读取进程级 256 条 span ring buffer；server 记录 inbound span，client 可通过 `with_tracing()` 记录 outbound span。span 名称是 `service.Endpoint`，按 Go tracer 规则生成 trace/span id，失败时带 `error` metadata。`Debug.*` 请求自身不记录 span。
- `Debug.Log`：从 1024 条 tracing 日志 ring buffer 读取或流式推送 Go `Record`。
- `Debug.MessageBus`：双向流，对每条 `BusMsg` 回复 `Request received!`。

---

## 4. Rust 核心接口与人体工学设计

### 4.1 动态插件注册表与 Builder 装配
使用 Stable Rust Edition 2024。插件边界通过对象安全动态句柄（`Arc<dyn Registry>`、`Arc<dyn Transport>`、`Arc<dyn Broker>`、`Arc<dyn Store>` 等）接入工厂注册表。库用户启用根 crate 的插件 feature 后调用 `rust_micro::register_plugins()`；`micro-cli` 在启动时自动注册当前编译启用的插件：

当前已落地的写法（与 [`examples/greeter.rs`](../examples/greeter.rs) 一致）：

```rust
use rust_micro::prelude::*;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct HelloRequest { pub name: String }

#[derive(Serialize, Deserialize)]
pub struct HelloResponse { pub greeting: String }

#[derive(Default)]           // #[handler] 通过 Default 构造实例
pub struct Greeter;

#[rust_micro::handler]       // 每个 pub async 方法生成一个 Handler
impl Greeter {
    // 支持显式接收 Context，也支持省略 Context 的简写签名
    pub async fn hello(&self, ctx: Context, req: HelloRequest) -> Result<HelloResponse> {
        let trace_id = ctx.value("X-Trace-Id").unwrap_or("none");
        Ok(HelloResponse {
            greeting: format!("Hello {}, trace={}", req.name, trace_id),
        })
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    rust_micro::logger::init_from_env()?;
    let config = rust_micro::cmd::Config::from_env_and_args()?; // CLI 参数与 MICRO_*

    let service = Service::builder()
        .name("greeter")
        .version("1.0.0")
        .wrap_handler(rust_micro::server::wrapper::trace())
        .from_config(config)
        .build()?;

    for handler in Greeter::handlers() {
        service.handle(handler)?;
    }

    service.run().await
}
```

> [!NOTE]
> M2 已实现 handler/call/stream/subscriber 四类原生 Wrapper，以及
> `server::wrapper::tower_layer` 与 `server::wrapper::HandlerLayer` 双向桥接。

### 4.2 模块化单体支持 (`service::Group`)
**已实现。** `Group::new(Vec<Service>)` 接收预构建的 `Service`，校验共享的
`Registry` 与 `Broker`，提供全有或全无启动、失败回滚和反序停止。各成员保留
独立 `Server`、`Client` 与端口，开发期单进程运行，生产期可拆分为独立进程。

---

## 5. v0.1 Alpha 交付范围与 v0.2 Roadmap

下表区分已实现内容与下一阶段目标。每项验证证据见 [`STATUS.md`](./STATUS.md)。

| 模块分类 | v0.1 Alpha 已实现 | v0.2 Roadmap：未实现驱动或增强 |
| :--- | :--- | :--- |
| **生命周期** | `service`, `service::Group`, `cmd`, 单一 `micro` binary；feature-gated plugin factories | server connection draining、全面的任务取消与优雅排空 |
| **RPC 通信** | HTTP/1.1、raw H2C 与 Rust `h2c-framed`；HTTP/gRPC transport TLS（PEM 或自签证书、ALPN、mTLS 身份）；etcd/Consul/NATS/RabbitMQ 驱动 TLS；`HTTPS_PROXY`/`NO_PROXY` 与固定 URL 的 CONNECT 代理；tonic gRPC 与 NATS request/reply transports；客户端空闲连接池（100/地址、60s TTL） | - |
| **编解码** | JSON、Protobuf、bytes 与 Rust length-delimited framing | 增补 codec 组合；Go `net/rpc` jsonrpc/protorpc 明确不适配 |
| **发现与路由** | mDNS、memory、etcd、Consul、NATS；多版本 `get_services` 聚合与 watcher 事件；etcd 原生 watch、Consul catalog 与 service-level blocking query、NATS broadcast query/watch；random、round-robin selector | 单版本兼容 API 的多版本化 |
| **异步消息与事件** | memory/HTTP broker；NATS、Redis、RabbitMQ、Kafka broker；NATS queue group 与 RabbitMQ durable queue 订阅选项；Kafka consumer group 与 offset commit；events memory/file | - |
| **配置与状态** | config file/env/args/memory 与 file watch；memory/file store 和 cache；SQL store | `config(etcd/consul)`、`store(redis)`、Redis/store-backed cache |
| **安全与可观测** | `NoopAuth`、HS256/RS256 JWT、规则 wrapper、tracing subscriber、Health/Stats/Trace/Log/MessageBus 端点、inbound span 与 opt-in outbound span ring；`otel` feature 提供 W3C `traceparent` 传播与 OTLP/gRPC 导出 | - |
| **HTTP 与网关** | Axum/WebSocket service；`rpc`、JSON/protobuf `api`、`event`、`proxy` | 网关 TLS、限流与生产级请求策略 |
| **Handler 生命周期** | `#[handler]` / `#[service]` 按 `Default` 创建无状态实例 | 支持注入有状态 handler 实例与生命周期管理 |

`Debug.Trace` 按 Go 默认 tracer 的语义维护进程级 256 条 span；client 的 `with_tracing()` 记录 outbound span。`Debug.Stats` 保留 Go `StatsResponse` 的字段形状；memory/threads/gc 是 Go runtime 专有指标，Rust 返回 0；requests/errors 也为 0，因为默认服务不安装 Go 的 `HandlerStats` wrapper。

---

## 6. Rust 代码风格规范与 `tokio` `tracing` 可观测性标准

为了避免“把 Go 代码逐行翻译成带 Go 味的 Rust”，本项目强制执行以下地道 Rust 工程规范与 `tracing` 观测规范：

> [!NOTE]
> 本节规范已落盘为独立文档 [`docs/CODE_STYLE.md`](./CODE_STYLE.md)，是代码评审与 CI 门禁的正式依据；下方为要点摘要。

### 6.1 地道 Rust API 与编码惯用法（Rust API Guidelines）
1. **命名与方法约定**：
   - 模块、函数、变量统一 `snake_case`；类型、Trait、枚举变体统一 `UpperCamelCase`；常量与静态量统一 `SCREAMING_SNAKE_CASE`。
   - **杜绝 Go 风格 `get_*` 前缀**：只读访问器直接命名（如 `ctx.metadata()` 而非 `ctx.get_metadata()`）；类型转换严格遵循 Rust 语义约定（`as_*` 零成本借用、`to_*` 有开销转换、`into_*` 消费所有权、`try_*` 返回 `Result`）。
   - 用类型安全的 **Builder 模式**（`Service::builder().name(...).build()`）替代 Go 的变参 `...Option` 函数切片。
2. **所有权、零拷贝与错误处理**：
   - 网络传输、编解码与帧缓冲统一使用 `bytes::Bytes` / `bytes::BytesMut`，避免热路径上不必要的 `Vec<u8>` / `String` 克隆；函数入参优先接受 `impl Into<String>` / `&str` / `&[u8]`。
   - **库代码零 Panic 原则**：`crates/` 下所有非测试代码严禁使用 `unwrap()`、`expect()`、`panic!()`、`todo!()`；公共 fallible APIs 使用统一的 `micro_core::errors::Error`。仅在增加上下文有价值时新增模块错误类型，不强制每个模块引入 `thiserror`。
   - **安全与并发纪律**：
     - Workspace 级别启用 `unsafe_code = "forbid"`（除非极特殊底层 FFI 并在独立模块显式评审）。
     - 严禁跨 `.await` 持有 `std::sync::Mutex` / `RwLock` 守卫；短同步临界区使用无锁容器或 `parking_lot`，跨异步边界统一使用 `tokio::sync`。
     - 新增后台任务需要继承当前 `tracing` span 并明确取消/JoinHandle 所有权。v0.1 仍有 detached listener 和 broker tasks；完整取消、排空与续约管理列入 v0.2。
3. **格式化与静态检查门禁**：
   - 仓库根目录提供 stable `rustfmt.toml`（`edition = "2024"`、`max_width = 100` 等稳定选项）。
   - 根 `Cargo.toml` 统一配置 `[workspace.lints.rust]` 与 `[workspace.lints.clippy]`；`clippy::all` 为 deny，pedantic 当前为 allow，并显式禁止库代码中出现 `clippy::print_stdout`、`clippy::dbg_macro`、`clippy::unwrap_used`。
   - 所有公开模块、Trait 与核心 API 必须编写 Rustdoc（`///`）注释。

### 6.2 `tokio` `tracing` 结构化日志与分布式追踪规范
全框架以 `tokio` 生态的 **`tracing`** 作为唯一日志与链路追踪原语（严禁混用 `log` crate 或 `println!`）：

1. **与 `micro_core::logger` 的关系**：
   - `micro_core::logger` 内部基于 `tracing-subscriber` 封装，自动响应 `MICRO_LOG_LEVEL` 与 `RUST_LOG`（`EnvFilter`），开箱支持人类可读（Pretty/Compact）与生产级 JSON 两种输出格式，并提供 `logger::init` / `init_from_env` 与运行时 `reload`；框架不提供额外 Layer 注入钩子。
2. **结构化事件规范（Structured Logging）**：
   - 始终将动态上下文字段作为结构化属性记录，保持消息模板静态简洁：
     ```rust
     tracing::info!(
         micro.service = %service_name,
         micro.endpoint = %endpoint,
         micro.id = %req_id,
         elapsed_ms = elapsed.as_millis() as u64,
         "rpc request handled"
     );
     ```
   - 日志级别语义：
     - `error!`：不可恢复的内部故障、依赖连接彻底断开、未预期协议错误；
     - `warn!`：可重试失败、节点摘除、配置回退、非法客户端请求；
     - `info!`：服务启动/停机、端口监听、服务注册/注销、关键状态切换；
     - `debug!`：单次 RPC 路由选择、Codec 协商、Broker 投递；
     - `trace!`：原始 Transport 帧收发、Header 列表、心跳续约细节。
3. **异步 Span 与 `#[tracing::instrument]` 约定**：
   - RPC call/stream 边界和 server 生命周期带 `tracing` span；所有 `tokio::spawn` future 继承调用点 span。为新增核心异步边界补充结构化 span。
   - **必须显式 `skip(...)`**：对 `self`、请求/响应 Body、敏感凭据（Token/Password）必须使用 `skip(self, req, body)`，避免大对象格式化开销与敏感信息泄露。
   - 跨线程/跨任务 `tokio::spawn` 时必须显式 `.instrument(tracing::Span::current())` 保持异步链路上下文不丢失。
4. **跨进程分布式追踪传播**：
   - Client 发送 `Micro-Id`；启用 `otel` feature 时从 `Micro-Trace-Id`/`Micro-Span-Id` 注入 W3C `traceparent`。Server 将 incoming headers 放入 Context，并在启用 `otel` 时用 `traceparent` 播种 trace ring 与 OTel span parent。
   - `logger::init` 在 `otel` feature 下读取 `OTEL_EXPORTER_OTLP_ENDPOINT`，通过 OTLP/gRPC 导出 span。

---

## 7. 五阶段实施与验收里程碑

> [!TIP]
> 每个里程碑均要求 `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test` 零警告通过，且从 **M1** 起即跑通与真实 Go 版 `go-micro/v5` 的跨语言自动化互通测试，确保地基完全稳固后再向上叠加外围模块。
>
> **当前进度**：v0.1 Alpha 范围和真实验证状态见 `docs/STATUS.md`；§5 Roadmap 项不作为本版已交付声明。

1. **Milestone 1 — 核心协议地基、工程规范与 Go 双向互通闭环**
   - 建立 6-Crate Workspace 骨架，落地 `rustfmt.toml`、`[workspace.lints]`（Clippy 门禁）与 `tracing` / `tracing-subscriber` 基础观测体系。
   - 完成 `metadata`, `errors`, `logger` (`tracing` 封装), `codec`（JSON + Protobuf + RPC 帧封装）, `transport` (`memory` + `http`), `registry` (`memory` + `mdns` zlib/hex 兼容实现), `selector`, `broker` (`memory` + `http`), `server`, `client`, `debug`, `cmd`, `service` (含 `Group`)。
   - 建立 `tests/go-interop`：使用 Go `go-micro.dev/v5` 客户端/服务端验证文档列出的 JSON/Protobuf、Health、HTTP/1.1 unary、H2C stream/adapter 与 gRPC 路径。HTTP/1.1 streams 为 Rust-only（单请求/响应对上的 length-prefixed frames），不对官方 Go HTTP/1.1 stream 对拍。mDNS 对拍的 Go registry 和 H2C 一侧使用测试 adapter，边界见 `tests/go-interop/README.md`。
2. **Milestone 2 — 双模代码生成与 Tower 中间件生态**
   - 实现 `crates/micro-macros`：`#[rust_micro::handler]` / `#[rust_micro::service]` 过程宏，自动生成路由绑定与 `registry::Endpoint` 参数结构描述。
   - 实现 `crates/micro-build`：基于 `prost-build` + vendored `protoc` 从 `.proto` 生成 `go-micro` 兼容的 Rust Server Trait 与 Client Stub，并与 Go `protoc-gen-micro` 生成代码对拍。
   - 完成四类原生 Wrapper 与 `tower::Layer` 双向桥接器。
3. **Milestone 3 — 状态与治理套件 (`config` / `store` / `cache` / `auth` / `events`)**
   - 完成多源动态合并 `config`（`Source::{File, Env, Args, Memory}` 统一接口、`file` 热更新 Watch、路径读取与按声明顺序覆盖）。
   - 完成 `store` 与 `cache`（`memory` + `file` 本地持久化，支持前缀查询、分页、TTL 过期）。
   - 完成 `auth`（`noop` + `jwt` 签发/验签与基于 `Rule` 的 Handler 鉴权 Wrapper）及 `events` 事件流。
4. **Milestone 4 — `web`、`api` 网关与 `micro-cli` 工具**
   - `web::Service` 托管 `axum::Router` / WebSocket 并注册服务；TTL 续约循环的可靠性增强列入 v0.2。
   - 完成 `api` 网关核心（header 或路径到服务名的动态解析 + `rpc` / `proxy` / `event` / `api` 四种转发模式）。
   - 完成 `crates/micro-cli`（`micro services`、`micro describe`、`micro generate`、`micro call`、`micro stream`、`micro health`、`micro new` 脚手架、`micro skill install`），并暴露可复用 library API 供业务自定义 CLI/脚手架使用。
5. **Milestone 5 — 外部基础设施插件全家桶与 Docker 联调套件**
   - 在 `crates/micro-plugins` 中实现 `grpc`、`etcd`、`consul`、`nats`、`redis`、`rabbitmq`、`kafka`、`sqlx` (Postgres/MySQL/SQLite) 驱动并接入 `cmd` 插件工厂。
   - 编写 `docker-compose.yml` 与跨中间件 Go <-> Rust 联调集成测试，输出完整的架构说明文档 `docs/ARCHITECTURE.md` 与示例工程 `examples/`。
