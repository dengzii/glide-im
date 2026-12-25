# Glide IM

基于 Go 的即时消息服务，提供 WebSocket 长连接、消息路由、频道订阅和 RPC 管理能力。

[![Go](https://img.shields.io/badge/Go-1.22%2B-00ADD8?logo=go)](go.mod)
[![License](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

## 核心能力

- WebSocket 接入、心跳检测、会话管理和重复登录处理
- 单聊、频道消息、自定义消息及 ACK 回执
- 频道订阅、读写权限、禁言和消息扇出
- AES-GCM 登录凭证、消息票据、凭证过期与防重放
- 可插拔存储，支持 MySQL、Kafka 和自定义实现
- Prometheus 指标、Docker 部署及多架构镜像发布

## 架构

```mermaid
flowchart LR
    Client[客户端] -->|WebSocket / JSON| Gateway[长连接网关]
    Business[业务后端] -->|凭证与票据| Client
    Business -->|rpcx / Protobuf| RPC[RPC 管理接口]
    RPC --> Gateway
    RPC --> Channel[频道订阅]
    Gateway --> Router[消息路由]
    Router --> Gateway
    Router --> Channel
    Router --> Store[可插拔存储]
    Channel --> Gateway
    Channel --> Store
    Gateway --> Client
```

默认入口只启动 WebSocket；TCP 仅为底层扩展组件，不属于公共接入协议。

## 快速开始

要求 Go 1.22+。默认配置无需 MySQL、Kafka 或 Redis。

```bash
git clone https://github.com/glide-im/glide.git
cd glide
go run ./cmd/glide-server
```

默认地址：

| 服务 | 地址 |
| --- | --- |
| WebSocket | `ws://127.0.0.1:8083/ws` |
| RPC | `127.0.0.1:8092`，服务名 `im_rpc_server` |
| Metrics | `http://127.0.0.1:9090/metrics` |

Docker 部署：

```bash
docker compose up -d --build im
```

Compose 使用 [`config/config.docker.toml`](config/config.docker.toml)。MySQL 和 Redis 位于 `storage` profile；启用消息历史前需准备数据库及 `im_chat_message` 表。

## 配置

完整配置见 [`config/config.toml`](config/config.toml)。

| 配置 | 说明 |
| --- | --- |
| `CommonConf.SecretKey` | 登录凭证密钥，需与业务后端一致 |
| `CommonConf.StoreMessageHistory` | 开启消息历史存储 |
| `CommonConf.DirectDispatch` | 同步处理消息，仅适合低延迟 Handler |
| `WsServer.ID` / `Addr` / `Port` | 网关节点与监听配置 |
| `IMRpcServer.Addr` / `Port` / `Name` | RPC 监听配置 |
| `Log.Level` / `Metrics` | 日志与监控配置 |

开启历史存储后，优先使用非空 `Kafka.address`，否则使用 MySQL。默认不持久化历史消息。

## 接入

客户端流程：

```text
业务后端签发凭证 → 连接 WebSocket → 接收 hello → authenticate → 获取消息票据 → 收发消息
```

WebSocket 使用 JSON 格式的 `GlideMessage`，核心字段为 `ver`、`seq`、`action`、`from`、`to`、`data` 和 `ticket`。

RPC 面向业务后端，提供：

- 连接管理：`UpdateClient`、`EnqueueMessage`
- 成员订阅：`Subscribe`、`UnSubscribe`、`UpdateSubscriber`
- 频道管理：`CreateChannel`、`UpdateChannel`、`RemoveChannel`、`Publish`

Go 调用方可使用 `pkg/imclient`，并同时检查 RPC error 和 `Response.code`。

详细协议与代码示例：

- [第三方接入指南](docs/接入指南.md)
- [服务接口文档](docs/服务接口文档.md)
- [RPC 客户端示例](example/client/rpc_client_example.go)

## 当前限制

- 默认实现没有完整的离线消息自动推送闭环。
- `ack.group.msg` 和 `api.group.members` 当前为空实现。
- 默认认证不包含设备分量，同一用户重复登录会替换旧连接。
- 服务端不保证基于 `cliMid` 的强幂等，重发可能产生重复投递。
- `ack.message` 不代表对端收到，`ack.notify` 不代表已读。
- 内置 MySQL 单聊历史要求用户 ID 为数字，频道消息存储为空实现。

## 生产建议

- 更换默认密钥，使用 WSS，并限制 Origin、消息大小和请求频率。
- RPC 无内置认证与 TLS，仅允许可信内网访问。
- 客户端应通过 `cliMid` 去重，并对超时请求采用有限重试。
- 根据 Handler 延迟和压测结果决定是否开启 `DirectDispatch`。

监控配置与告警建议见 [Prometheus 监控文档](docs/Prometheus监控.md)。

## 开发

```bash
go test -short ./...
```

完整测试 `go test ./...` 还需要本地 WebSocket 服务和 Kafka Broker。主要代码位于 `pkg/gate`、`pkg/messaging`、`pkg/subscription`、`pkg/store`、`pkg/imclient` 和 `internal/imrpc`。

## 相关项目

- [Dart SDK](https://github.com/glide-im/glide_dart_sdk)
- [Flutter 客户端](https://github.com/glide-im/glide-chat)
- [业务 HTTP API](https://github.com/glide-im/api)

## License

[MIT](LICENSE)
