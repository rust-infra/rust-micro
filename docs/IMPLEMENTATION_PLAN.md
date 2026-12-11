# `rust-micro` 实施计划：架构设计与 `go-micro` v5 协议对齐方案

> 本文是项目的**计划与决策记录**（plan of record）。代码规范见 [`CODE_STYLE.md`](./CODE_STYLE.md)，
> 架构与线级协议契约见 [`ARCHITECTURE.md`](./ARCHITECTURE.md)，完成度见 [`STATUS.md`](./STATUS.md)。
>
> [!IMPORTANT]
> **实施状态（最新）**
>
> * **M1 已完成**：19 模块内核（errors/metadata/context/logger/codec/transport/registry/selector/broker/server/client/service/cmd/debug + store/cache/config/events 内存实现），`memory` 与 `http`(hyper) 传输、`memory` 与 `mdns`(zlib+hex TXT) 注册中心，`cargo test --workspace` 72 项通过、4 项在沙箱或无组播环境下忽略（HTTP 传输测试在沙箱外已跑通）。
> * **M2 部分完成**：`#[rust_micro::handler]` 已可用且有 5 项集成测试；`.proto` 生成因本机离线缓存缺少 `prost-build`/`protox` 而不可运行，`micro-build` 返回可操作的 503 说明。
> * **M3/M4/M5 部分完成**：store/cache/config/events 内存驱动、`micro` CLI 子命令可用；`web`/`api`、外部中间件驱动、docker-compose 联调尚未实现（逐项原因见 STATUS.md）。
> * **Go 对拍**：`tests/go-interop` 已就绪，但本机无 Go module 缓存与网络，无法执行；Rust 侧已离线断言相同的报文头/错误信封/注册 JSON/TXT 字节。

构建说明：本机无网络，`.cargo/config.toml`（**已 gitignore**，模板见 [`.cargo/config.toml.example`](../.cargo/config.toml.example)）把 crates.io 替换为 `.vendor` 目录源，`scripts/vendor.sh` 可重建。联网机器克隆后不带该配置，cargo 正常走 crates.io；各驱动与里程碑的完成度以 [`STATUS.md`](./STATUS.md) 为准。

> [!IMPORTANT]
> **核心准则**：完整复刻 `github.com/micro/go-micro` (v5) 除 `agent`（LLM/MCP）以外的全部 19 个核心模块、插件生态与 CLI 体验，并在**网络传输帧、消息头、编解码、错误模型及服务注册数据结构**上与官方 Go 版保持 100% 线级兼容，以真实 Go <-> Rust 双向互调对拍作为一致性验收基准。

---

## 1. 已对齐的核心架构决策

| 编号 | 决策维度 | 已确认方案 |
| :--- | :--- | :--- |
| **D1** | **跨语言协议定位** | 与 `go-micro` v5 **100% 线级协议及注册中心元数据兼容**，支持 Go 与 Rust 服务零改造混部互调 |
| **D2** | **框架模块范围** | 除 `agent` 外**全量 19 个模块**（`service`, `server`, `client`, `transport`, `codec`, `registry`, `selector`, `broker`, `metadata`, `errors`, `logger`, `config`, `store`, `cache`, `auth`, `events`, `web`, `api`, `debug`） |
| **D3** | **CLI 与运行时装配** | 实现运行时 `cmd`（自动解析 `--registry=...` 等参数与 `MICRO_*` 环境变量动态装载插件）+ 独立 `micro` / `cargo-micro` CLI 工具（`services`, `call`, `stream`, `health`, `new`） |
| **D4** | **RPC 服务定义方式** | **双模支持**：`micro-build`（`.proto` 编译生成强类型桩代码）+ `#[micro::handler]` 过程宏（纯 Rust `struct` + `serde` 零 proto 开发并自动导出 Endpoint Schema） |
| **D5** | **插件后端范围** | 全套内置零依赖默认驱动 + Cargo features 外部驱动全家桶（**gRPC、Etcd、Consul、NATS、Redis、RabbitMQ、Kafka、Postgres / MySQL / SQLite**） |
| **D6** | **Workspace 拓扑** | 分层多 Crate + 顶层门面：`rust-micro` + `micro-core` + `micro-macros` + `micro-build` + `micro-plugins` + `micro-cli` |
| **D7** | **上下文与中间件** | 显式 `Context`（携带 `Metadata` / `Deadline` / `Account`，宏支持省略 `Context` 的简写）+ 原生四类 Wrapper + `tower::Layer` 双向桥接 |
| **D8** | **Web 与 API 网关** | `web::Service` 原生支持挂载 `axum::Router` / `tower` HTTP 服务；`api` 模块完整实现 `rpc` / `proxy` / `event` / `api` 四种网关处理器模式 |
| **D9** | **一致性验收体系** | 内置 `tests/go-interop`（真实 Go 1.27 `go-micro/v5` 与 Rust 双向互调测试）+ `docker-compose.yml` 全套外部中间件集成联调 |
| **D10** | **编译器与依赖策略** | **Rust Edition 2024 + 允许使用 Nightly 特性**优化异步 Trait/闭包实现；网络与存储优先采用纯 Rust 异步生态（`rustls`, `sqlx`, `mdns-sd`, `rskafka`）免除 C 库编译痛点 |
| **D11** | **代码风格与可观测性** | 严格遵循地道 Rust API 规范、`rustfmt.toml` + `[workspace.lints]`（`clippy -D warnings`、`forbid(unsafe_code)`），全框架统一引入 **`tokio` `tracing`** 作为结构化日志与 Span 追踪底座 |

---

## 2. Cargo Workspace 拓扑与模块映射

```mermaid
flowchart TD
    Facade["rust-micro (顶层门面 Crate / Re-exports & Feature Flags)"]
    Core["crates/micro-core (19 个核心模块 Trait + 全套内置零依赖驱动)"]
    Macros["crates/micro-macros (#[handler] / #[service] 过程宏)"]
    Build["crates/micro-build (.proto 编译期代码生成器)"]
    Plugins["crates/micro-plugins (gRPC / Etcd / Consul / NATS / Redis / MQ / SQL)"]
    Cli["crates/micro-cli (cargo-micro / micro 命令行工具)"]
    Interop["tests/go-interop (官方 Go go-micro/v5 双向对拍测试套件)"]

    Facade --> Core
    Facade --> Macros
    Facade -. "Cargo features 按需启用" .-> Plugins
    Plugins --> Core
    Build --> Core
    Cli --> Facade
    Interop --> Facade
```

### 目录结构规划（目标布局；实际文件以仓库为准，`web/`、`api/` 尚未创建）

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
│   │       ├── codec/          # Message 帧与 json/proto/jsonrpc/protorpc/bytes/grpc 编解码
│   │       ├── config/         # 多源动态合并配置 (file/env/flag/memory) + 热重载 Watcher
│   │       ├── debug/          # Debug.Health / Debug.Stats 内置端点与链路追踪元数据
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
│   ├── micro-macros/           # #[micro::handler] 属性宏与 Endpoint Schema 自动提取
│   ├── micro-build/            # prost-build + protox 纯 Rust .proto 客户端/服务端生成
│   ├── micro-plugins/          # 外部基础设施驱动 (按 feature 隔离编译)
│   │   └── src/
│   │       ├── grpc/           # gRPC Transport / Server / Client (基于 tonic/h2)
│   │       ├── registry/       # etcd, consul, nats
│   │       ├── broker/         # nats, redis, rabbitmq (lapin), kafka (rskafka)
│   │       ├── store/          # redis, postgres, mysql, sqlite (基于 sqlx)
│   │       └── config/         # etcd, consul 动态配置源
│   └── micro-cli/              # `micro` / `cargo-micro` 可执行工具
├── tests/
│   └── go-interop/             # Go 1.27 + go-micro/v5 跨语言自动化对拍程序与集成测试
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
  - `application/protobuf` / `application/octet-stream` -> `proto` / `protorpc`
  - `application/json` -> `json`
  - `application/json-rpc` -> `jsonrpc`
  - `application/grpc` / `application/grpc+proto` / `application/grpc+json` -> `grpc`
  - `application/raw` -> `bytes`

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
   `Service { name, version, metadata, endpoints: Vec<Endpoint>, nodes: Vec<Node> }`，其中 `Node.metadata` 自动写入 `transport`、`broker`、`server`、`protocol`（如 `"mucp"` 或 `"grpc"`），供对端 Client 自动感知协议。
2. **mDNS 零配置互通规范（极其关键）**：
   `go-micro` 的 mDNS 插件并不是直接存明文键值对，而是将 `mdnsTxt { service, version, endpoints, metadata }`：
   - **Step 1**: 序列化为 JSON 字节流；
   - **Step 2**: 使用 **zlib** 压缩；
   - **Step 3**: 编码为小写 **Hex 十六进制字符串**；
   - **Step 4**: 按每段最大 **255 字节**切片写入 DNS-SD TXT 记录，并在默认域（`micro` / `_services`）广播 SRV + TXT 记录。
   Rust 侧使用 `flate2` (zlib) + `hex` + `mdns-sd` 严格执行相同编解码流水线，确保本机启动即与 Go 服务互相发现。
3. **Etcd & Consul 存储规范**：
   - **Etcd**：默认路径前缀 `/micro/registry/{service_name_escaped}/{node_id}`，值为 `registry::Service` 单节点 JSON，配合 Etcd Lease TTL 续约与 Watch 事件转换。
   - **Consul**：对接 `/v1/agent/service/register` 与 `/v1/health/service/{name}`，将 `version`、序列化后的 `endpoints` 与 `metadata` 按 `go-micro` 标签/Meta 编码规范写入。

### 3.4 内置调试端点 (`Debug.*`)
每个 `Server` 启动时默认自动挂载内置处理器（对齐 `micro health` / `micro stats` 命令）：
- `Debug.Health`：返回 `{"status": "ok"}`（兼容 Protobuf & JSON 双编码）
- `Debug.Stats`：返回进程启动时长、请求计数、内存及活跃连接指标

---

## 4. Rust 核心接口与人体工学设计

### 4.1 动态插件注册表与 Builder 装配
利用 Nightly Rust Edition 2024，内部组合使用原生异步 Trait，插件边界提供统一的对象安全动态句柄（`Arc<dyn Registry>`、`Arc<dyn Transport>`、`Arc<dyn Broker>`、`Arc<dyn Store>` 等），并通过全局 `PluginRegistry` 支持按字符串名称构造实例（满足 `--registry=etcd` / `MICRO_BROKER=nats` 动态切换）：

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
> `tower::Layer` 桥接（`.layer(...)`）是 M2 的剩余项，尚未实现；当前中间件只有原生 `HandlerWrapper`。

### 4.2 模块化单体支持 (`service::Group`)
**尚未实现。** 目标是支持在单个 Rust 二进制进程中同时编排多个 `Service`（共享底层 `Registry` 与 `Broker`，各自拥有独立的 `Server`、`Client` 与端口），开发期单进程一键运行，生产期零代码改动拆分为独立微服务进程。当前 `Service` 已经是“一个 server + 一个 client + 共享 registry/transport”的组合，`Group` 只需在此之上加编排层。

---

## 5. 全量模块与插件对照表

> 下表是**目标**覆盖范围。当前实际可用的是 `micro-core` 的内置驱动；`micro-plugins` 尚无驱动实现，`driver_status()` 会如实报告可用性，逐项原因见 [`STATUS.md`](./STATUS.md)。

| 模块分类 | 模块名 | 内置零依赖驱动 (`micro-core`) | Feature-Gated 外部驱动 (`micro-plugins`) |
| :--- | :--- | :--- | :--- |
| **生命周期** | `service`, `cmd` | `Single Service`, `service::Group`, Flag/Env 解析器 | 动态注册所有已启用 Feature 的外部驱动工厂 |
| **RPC 通信** | `server`, `client`, `transport` | `http` (`mucp` 协议，HTTP/1.1 & H2), `memory` | `grpc` (`tonic` / HTTP2 双向流), `nats` |
| **编解码** | `codec` | `proto`, `json`, `protorpc`, `jsonrpc`, `bytes`, `grpc`, `text` | — |
| **发现与路由** | `registry`, `selector` | `mdns` (默认), `memory`; `random`, `roundrobin` | `etcd`, `consul`, `nats` |
| **异步消息** | `broker`, `events` | `http` (默认), `memory`, `file` (events) | `nats`, `redis`, `rabbitmq`, `kafka` |
| **配置与存储** | `config`, `store`, `cache` | `memory`, `file` (`notify` 热监听), `env`, `flag` | `etcd`, `consul` (config); `redis`, `postgres`, `mysql`, `sqlite` (store/cache) |
| **安全与可观测** | `auth`, `debug`, `logger`, `metadata`, `errors` | `noop`, `jwt` (`rustls`/纯 Rust 验签); `tracing` 桥接; `Debug.Health/Stats` | — |
| **HTTP 与网关** | `web`, `api` | `axum::Router` 容器; `rpc`, `proxy`, `event`, `api` 四种网关处理器 | — |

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
   - **库代码零 Panic 原则**：`crates/` 下所有非测试代码严禁使用 `unwrap()`、`expect()`、`panic!()`、`todo!()`；内部错误统一用 `thiserror` 建模，并实现向 `micro_core::errors::Error` 的无损转换（`From`）。
   - **安全与并发纪律**：
     - Workspace 级别启用 `unsafe_code = "forbid"`（除非极特殊底层 FFI 并在独立模块显式评审）。
     - 严禁跨 `.await` 持有 `std::sync::Mutex` / `RwLock` 守卫；短同步临界区使用无锁容器或 `parking_lot`，跨异步边界统一使用 `tokio::sync`。
     - 后台任务（mDNS 监听、心跳续约、Broker 消费循环）统一由 `tokio_util::sync::CancellationToken` 与 `JoinSet` 管理，确保优雅停机无任务泄漏。
3. **格式化与静态检查门禁**：
   - 仓库根目录提供 `rustfmt.toml`（`edition = "2024"`、`max_width = 100`、`imports_granularity = "Crate"`、`group_imports = "StdExternalCrate"`）。
   - 根 `Cargo.toml` 统一配置 `[workspace.lints.rust]` 与 `[workspace.lints.clippy]`，开启 `clippy::all`、`clippy::pedantic`（按需放行少量噪音项），显式禁止库代码中出现 `clippy::print_stdout`、`clippy::dbg_macro`、`clippy::unwrap_used`。
   - 所有公开模块、Trait 与核心 API 必须编写 Rustdoc（`///`）注释。

### 6.2 `tokio` `tracing` 结构化日志与分布式追踪规范
全框架以 `tokio` 生态的 **`tracing`** 作为唯一日志与链路追踪原语（严禁混用 `log` crate 或 `println!`）：

1. **与 `micro_core::logger` 的关系**：
   - `micro_core::logger` 内部基于 `tracing-subscriber` 封装，自动响应 `MICRO_LOG_LEVEL` 与 `RUST_LOG`（`EnvFilter`），开箱支持人类可读（Pretty/Compact）与生产级 JSON 两种输出格式，同时允许用户注入自定义 `tracing_subscriber::Layer`（如 `tracing-opentelemetry` / `tokio-console`）。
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
   - 核心异步入口（`Client::call`、`Server::handle_request`、`Broker::publish`、`Registry::register`）统一挂载 `tracing::Span` 或 `#[tracing::instrument]`。
   - **必须显式 `skip(...)`**：对 `self`、请求/响应 Body、敏感凭据（Token/Password）必须使用 `skip(self, req, body)`，避免大对象格式化开销与敏感信息泄露。
   - 跨线程/跨任务 `tokio::spawn` 时必须显式 `.instrument(tracing::Span::current())` 保持异步链路上下文不丢失。
4. **跨进程分布式追踪传播**：
   - `Client` / `Server` 内置 Tracing Wrapper 自动在当前 `tracing::Span` 与 `metadata::Metadata`（`Micro-Id`、`traceparent` / `X-Trace-Id`）之间执行注入与提取，确保 Go 与 Rust 服务跨进程调用时链路 ID 全程贯通。

---

## 7. 五阶段实施与验收里程碑

> [!TIP]
> 每个里程碑均要求 `cargo fmt --all -- --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test` 零警告通过，且从 **M1** 起即跑通与真实 Go 版 `go-micro/v5` 的跨语言自动化互通测试，确保地基完全稳固后再向上叠加外围模块。
>
> **当前进度**：M1 完成（含 HTTP/1.1/H2C streaming、HTTP Broker、
> `service::Group` 和完整 Go 双向互通矩阵）；M2 宏完成、`.proto` 生成阻塞；
> M3/M4/M5 见 `docs/STATUS.md`。

1. **Milestone 1 — 核心协议地基、工程规范与 Go 双向互通闭环**
   - 建立 6-Crate Workspace 骨架，落地 `rustfmt.toml`、`[workspace.lints]`（Clippy 门禁）与 `tracing` / `tracing-subscriber` 基础观测体系。
   - 完成 `metadata`, `errors`, `logger` (`tracing` 封装), `codec`（JSON + Protobuf + RPC 帧封装）, `transport` (`memory` + `http`), `registry` (`memory` + `mdns` zlib/hex 兼容实现), `selector`, `broker` (`memory` + `http`), `server`, `client`, `debug`, `cmd`, `service` (含 `Group`)。
   - 建立 `tests/go-interop`：使用本机 `go 1.27` 拉起官方 `go-micro/v5` 服务与客户端，自动化验收 **Go <-> Rust 双向 mDNS 服务发现、JSON/Protobuf RPC 调用、双向流（Streaming）、错误码透传、HTTP Broker 事件收发**。
2. **Milestone 2 — 双模代码生成与 Tower 中间件生态**
   - 实现 `crates/micro-macros`：`#[micro::handler]` / `#[micro::service]` 过程宏，自动生成路由绑定与 `registry::Endpoint` 参数结构描述。
   - 实现 `crates/micro-build`：基于 `prost-build` + `protox` 从 `.proto` 生成 `go-micro` 兼容的 Rust Server Trait 与 Client Stub，并与 Go `protoc-gen-micro` 生成代码对拍。
   - 完成四类原生 Wrapper 与 `tower::Layer` 双向桥接器。
3. **Milestone 3 — 状态与治理套件 (`config` / `store` / `cache` / `auth` / `events`)**
   - 完成多源动态合并 `config`（支持 `file` 热更新 Watch、`env`、`flag`、`memory` 及路径读取）。
   - 完成 `store` 与 `cache`（`memory` + `file` 本地持久化，支持前缀查询、分页、TTL 过期）。
   - 完成 `auth`（`noop` + `jwt` 签发/验签与基于 `Rule` 的 Handler 鉴权 Wrapper）及 `events` 事件流。
4. **Milestone 4 — `web`、`api` 网关与 `micro-cli` 工具**
   - 完成 `web::Service`（无缝托管 `axum::Router` / WebSocket 并自动向 `Registry` 注册续约）。
   - 完成 `api` 网关核心（路径到服务名的动态解析 + `rpc` / `proxy` / `event` / `api` 四种转发模式）。
   - 完成 `crates/micro-cli`（`micro services`、`micro call`、`micro stream`、`micro health`、`micro new` 脚手架）。
5. **Milestone 5 — 外部基础设施插件全家桶与 Docker 联调套件**
   - 在 `crates/micro-plugins` 中实现 `grpc`、`etcd`、`consul`、`nats`、`redis`、`rabbitmq`、`kafka`、`sqlx` (Postgres/MySQL/SQLite) 驱动并接入 `cmd` 插件工厂。
   - 编写 `docker-compose.yml` 与跨中间件 Go <-> Rust 联调集成测试，输出完整的架构说明文档 `docs/ARCHITECTURE.md` 与示例工程 `examples/`。
