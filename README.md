## Glide

Glide 是一个轻量、快速、稳定、可拓展的消息服务。定位为单体 IM 服务实现，提供长连接网关、消息路由、群聊/订阅等能力，并通过 RPC 对外暴露管理接口。

### 项目定位与边界

- 提供长连接接入、客户端会话管理、消息路由与转发等核心能力；默认入口启动 WebSocket，TCP 仅作为底层扩展组件。
- 支持群聊/订阅场景，面向业务侧提供 RPC 管理接口。
- 仅负责消息转发与存储等流程相关能力，用户体系、关系、群管理等由配套 HTTP API 服务负责。

### 架构概览

- **消息流转路径**：客户端连接（`pkg/conn`）→ 网关（`pkg/gate`）→ 路由层（`pkg/messaging`）→ 具体处理器（聊天/订阅/心跳等）→ 存储或分发。
- **管理路径**：业务 HTTP API 服务通过 RPC 调用本服务（`im_service/server`），执行踢人、推送、订阅管理等操作。
- **内部事件**：上线/下线通过 `internal.online` / `internal.offline` 触发内部路由与订阅联动。

### 模块详解

- `cmd/glide-server`: 服务启动入口与整体装配。
- `pkg/conn`: TCP/WS 连接抽象与服务端实现。
- `pkg/gate`: 长连接网关，负责客户端生命周期管理、鉴权、设置/解绑 id、推送与断连。
- `pkg/messaging`: 消息路由层，按消息类型分发到具体处理器（聊天、心跳、订阅、离线等）。
- `pkg/subscription` + `pkg/subscription/subscription_impl`: 频道/群聊订阅、权限校验与消息分发。
- `pkg/messages`: 公共消息协议、动作定义与编解码器，`GlideMessage` 为基础消息实体。
- `pkg/rpc` + `im_service/client|server`: 对外 RPC 管理接口与客户端封装。
- `pkg/store` + `internal/message_store_db`: 消息存储与持久化实现。
- `internal/world_channel`: 世界频道相关实现（示例场景）。
- `config`: 配置加载与默认配置。
- `pkg/hash`、`pkg/timingwheel`: 一致性哈希与定时轮等基础组件。

### 协议与动作

**消息结构（`GlideMessage`）**

- `ver`: 协议版本。
- `seq`: 消息序号，用于确认/重发等流程。
- `action`: 动作类型（字符串）。
- `from` / `to`: 发送者与接收者标识。
- `data`: 消息体（JSON），接收端在 `Data.Deserialize` 时进行反序列化。
- `ticket` / `sign`: 鉴权与签名相关字段（聊天/群聊消息会校验）。
- `extra`: 扩展字段。

**常用动作分类（`pkg/messages/actions.go`）**

- 系统/心跳：`hello`、`heartbeat`、`notify.*`
- 鉴权：`authenticate`
- 单聊/群聊：`message.chat`、`message.chat.resend`、`message.group`、`message.group.notify`
- ACK：`ack.request`、`ack.message`、`ack.group.msg`、`ack.notify`、`ack.offline`
- 用户状态：`api.state.sub`、`notify.state`
- 预留/空实现：`api.group.members`、`ack.group.msg`、`api.success`、`api.failed`
- 内部：`internal.online`、`internal.offline`

### 连接与鉴权流程

- **连接建立**：客户端连接后会收到 `Action=hello` 的欢迎消息，其中包含临时连接 id。
- **ID 结构**：客户端 id 由 `gateway_uid_device` 组成，临时 id 使用 `tmp@` 前缀。
- **登录鉴权**：客户端发送 `Action=authenticate`，`data` 内包含 `EncryptedCredential`。该凭证由业务服务生成，新接入使用 version 2 AES-GCM；version 1 AES-CBC 仅用于兼容。凭证包含 `user_id/device_id/connection_id/secrets` 等信息。
- **鉴权时效**：凭证时间戳超过 1500 秒或未来偏移超过 30 秒会被拒绝；新连接重放同一密文也会被拒绝。
- **重复登录处理**：默认认证使用空设备分量绑定用户连接（例如 `node1_uid_`），同一用户重复登录会触发旧连接踢下线逻辑（`notify.kickout`）。
- **消息鉴权**：对 `message.chat` / `message.group` / `message.chat.resend` 会校验 `ticket`，需携带由业务侧基于 `MessageDeliverSecret` 生成的签名票据，不合法则返回 `notify.forbidden`。

### 消息路由与处理

- `pkg/messaging` 初始化默认 Handler（聊天、群聊、心跳、订阅、内部在线/离线等）。
- 未匹配的动作会返回 `notify.unknown.action`，并记录日志。
- `messaging/offline_handler.go` 提供离线缓存辅助函数，但默认登录流程未启用自动离线推送，完整限制见接口文档。

### 订阅/群聊能力

- RPC 支持 `Subscribe/Unsubscribe/UpdateSubscriber`，以及 `Create/Update/RemoveChannel` 与 `Publish`。
- 默认频道更新支持 `muted/blocked`；`closed/type/parent/children` 当前为未完整实现的协议字段，详见接口文档。
- 群聊消息通过订阅层统一分发，`message.group.notify` 用于通知类事件。

### 存储与离线

- `CommonConf.StoreMessageHistory=true` 时使用 MySQL 或 Kafka 历史消息存储。
- `StoreOfflineMessage` 相关 Redis 辅助代码尚未形成默认自动推送闭环；内置 MySQL 离线方法也未实现，生产使用前需要完成自定义集成。
- 关闭历史与离线后可使用空存储运行；`pkg/store` 提供可替换接口和 Kafka 生产/消费示例。
- 离线消息的当前限制与 `ack.offline` 清理语义见 `docs/服务接口文档.md`。

### 配置与运行

- 配置示例：`config/config.toml`。
- 入口：`cmd/glide-server/main.go`，在仓库根目录运行 `go run ./cmd/glide-server`。
- 关键配置：
  - `CommonConf`: 消息存储开关与服务秘钥。
  - `Log`: 日志级别，支持 `debug` / `info` / `warn` / `error`，默认 `info`。
  - `WsServer`: WebSocket 监听地址与端口。
  - `IMRpcServer`: RPC 监听地址与端口。
  - `MySql` / `Redis`: 历史与离线消息持久化。
  - `Kafka`: 可选消息流转配置。

### Docker 部署

仓库提供多阶段 `Dockerfile` 与 `docker-compose.yml`，部署配置示例在 `deploy/config.toml`（挂载到容器 `/app/config/config.toml` 生效）。

- **最小部署**（默认不存消息历史，无需 MySQL/Redis）：

  ```bash
  docker compose up -d --build im
  ```

- **带存储部署**：在 `deploy/config.toml` 中开启 `StoreMessageHistory` 等开关，取消 `docker-compose.yml` 中 `depends_on` 注释，然后：

  ```bash
  docker compose --profile storage up -d --build
  ```

  注意：开启历史存储需要 MySQL 中已建好 `im_chat_message` 表（仓库暂未提供建表 SQL）；离线存储限制见上文「存储与离线」。

- 端口：`8083` WebSocket 客户端接入，`8092` RPC 管理接口（仅供业务 API 服务调用，生产环境请限制访问来源）。
- 构建默认使用 `goproxy.cn` 拉取依赖，海外环境可覆盖：`docker build --build-arg GOPROXY=https://proxy.golang.org,direct .`
- 生产环境务必修改 `deploy/config.toml` 中的 `SecretKey`、`JwtSecret` 与数据库密码。

**CI 自动发布**：`.github/workflows/docker-publish.yml` 在推送 `v*` tag（如 `v1.4.4`）时自动：

1. 构建 `linux/amd64` + `linux/arm64` 镜像并推送到 Docker Hub，标签为 `1.4.4` / `1.4` / `latest`；
2. 创建 GitHub Release（自动生成 release notes），附带二进制包：`glide-server_linux_amd64.tar.gz`、`glide-server_linux_arm64.tar.gz`、`glide-server_windows_amd64.zip`（均为二进制 + `config.toml`，与 `build/` 脚本产物一致）；带 `-` 的 tag（如 `v1.5.0-rc1`）会标记为 prerelease。

使用前需在仓库 Settings → Secrets and variables → Actions 配置 `DOCKERHUB_USERNAME`（Docker Hub 用户名）和 `DOCKERHUB_TOKEN`（Docker Hub Access Token）。发布示例：

```bash
git tag v1.4.4
git push origin v1.4.4
```

### 文档、示例与调用

- **第三方接入指南**：[docs/接入指南.md](docs/接入指南.md)（凭证生成、认证、票据、RPC 错误处理）。
- **权威接口协议**：[docs/服务接口文档.md](docs/服务接口文档.md)（完整动作表、字段、错误、重试及实现限制）。
- **Prometheus 监控**：[docs/Prometheus监控.md](docs/Prometheus监控.md)（配置、指标、PromQL 与告警建议）。
- RPC 客户端示例：[`example/client/rpc_client_example.go`](example/client/rpc_client_example.go)。
- API 调用示例：[`example/api/api_example.go`](example/api/api_example.go)。
- 历史设计记录：[docs/documents.md](docs/documents.md) 与 [docs/消息鉴权.md](docs/消息鉴权.md)；不作为当前接入依据。

**相关项目**

[Dart SDK](https://github.com/glide-im/glide_dart_sdk)

[Glide Flutter](https://github.com/glide-im/glide-chat)

[业务 HTTP API接口](https://github.com/glide-im/api)
