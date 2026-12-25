# Glide IM Rust SDK

与 `docs/服务接口文档.md` 的 WebSocket JSON 协议对应的客户端 SDK，按能力拆成一个 Cargo workspace。第三方可以只依赖连接和协议，也可以按需加上重连、本地存储，或直接使用完整客户端。

## 组件

依赖方向严格自上而下：`ffi → sdk → connection / store → core → proto`。

| crate | 内容 | 主要依赖 |
| --- | --- | --- |
| [`glide-im-proto`](crates/proto) | 协议信封、动作名、各数据结构和版本常量 | serde |
| [`glide-im-core`](crates/core) | 单条连接：`Transport` 抽象、握手、心跳、序号、请求与 ACK 关联、事件分发 | proto、tokio |
| [`glide-im-connection`](crates/connection) | 自动重连、指数退避、连接状态机、凭证续签 | core |
| [`glide-im-store`](crates/store) | `MessageStore` 接口、内存实现、可选的 SQLite 实现 | 无重依赖 |
| [`glide-im-sdk`](crates/sdk) | 完整客户端：组合以上各层，加上落库、去重、自动确认、发送状态和重发 | 以上全部 |
| [`glide-im-ffi`](crates/ffi) | 阻塞式 C ABI，构建为 `glide_sdk_ffi.dll` | sdk |

扩展点都是定义在下层、由上层或第三方实现的 trait：

- `Transport`（core）：默认实现基于 tokio-tungstenite，可以换成平台原生 socket 或其他 TLS 实现。
- `CredentialProvider`（connection）：每次建连获取新凭证。凭证只能使用一次，不能重放。
- `MessageStore`（store）：接入自己的数据库。

## 选择接入方式

### 只要连接和协议

```toml
glide-im-core = { path = "crates/core" }
```

```rust
use glide_im_core::{ClientConfig, Event, GlideClient, OutgoingMessage};

let (client, mut events) = GlideClient::connect(ClientConfig::new(url, credential)).await?;
let ack = client.send_chat("10002", ticket, OutgoingMessage::new(1, "hello")).await?;
while let Some(event) = events.recv().await {
    match event {
        Event::Chat(chat) => client.acknowledge(&chat).await?, // 自己确认接收
        _ => {}
    }
}
```

事件通过 `connect` 返回的单一接收者按序、不丢失地交付。需要多个消费者时，由这个接收者自行分发。

### 连接加自动重连

```rust
use glide_im_connection::{ConnectionManager, ReconnectPolicy};
use std::sync::Arc;

// 每次重连都会调用，应向业务后端申请新凭证。
let provider = || async { issue_credential_from_backend().await };
let (manager, mut events) = ConnectionManager::connect(
    ClientConfig::new(url, "unused"),
    Arc::new(provider),
    ReconnectPolicy::default(),
).await?;
// 断线期间发送会等待重连完成。
manager.wait_connected().await?;
let client = manager.client().expect("connected");
```

认证失败（包括凭证过期或重放）和被踢下线不会再重试，只有网络类错误才会重连。

### 完整客户端

```toml
glide-im-sdk = { path = "crates/sdk" }            # 默认开启 reconnect
glide-im-sdk = { path = "crates/sdk", features = ["sqlite"] }
```

```rust
use glide_sdk::{ClientConfig, Event, GlideClient, OutgoingMessage, ReconnectPolicy};
use std::sync::Arc;

let config = ClientConfig::new(url, "unused")
    .with_credential_provider(Arc::new(|| async { issue_credential_from_backend().await }))
    .with_reconnect_policy(ReconnectPolicy::default())
    .with_store(Arc::new(glide_sdk::store::sqlite::SqliteStore::open(path)?));
let client = GlideClient::connect(config).await?;
let mut events = client.subscribe();

let ack = client.send_chat("10002", ticket, OutgoingMessage::new(1, "hello")).await?;
let history = client.messages("10002", None, 50).await?;
```

只传固定凭证（`ClientConfig::new(url, credential)`）时不会重连，行为与连接层一致。

`glide-im-sdk` 的 feature：

| feature | 默认 | 作用 |
| --- | --- | --- |
| `reconnect` | 开 | 启用 `with_credential_provider` 和 `with_reconnect_policy` |
| `sqlite` | 关 | 提供 `store::sqlite::SqliteStore` |

SQLite 是重依赖，所以放在独立的 `glide-im-store` 里并通过 feature 开启，只依赖连接层的接入方不会编译它。

## 完整客户端的行为

- **接收**：收到的单聊先写入存储，按“发送者 + `cliMid`”去重，再自动发送 `ack.request`，最后才广播给订阅者。重复投递的消息只存储和确认一次。
- **发送状态**：出站消息依次经历 `queued`、`sending`、`sent`、`delivered`，失败时为 `failed`。`delivered` 表示对端确认收到，不是已读回执。
- **自动重发**：单聊的某次尝试结果不确定时（连接关闭或等待 ACK 超时），使用 `message.chat.resend` 和原来的 `cliMid` 重试，默认最多 3 次，可通过 `with_max_send_attempts` 调整。
- **群聊只发送一次**：协议没有群聊重发动作，服务端会把重复发送存成第二条消息。
- **重启后的未完成消息**：上次运行时处于 `queued` 或 `sending` 的出站消息会被标记为 `failed`，因为无法确定服务端是否已接收。应用可以用 `resend_message` 恢复。

需要留意的服务端限制：

- `message.chat.resend` 不会补写消息历史。如果首次尝试从未到达服务端，重发的消息可能不在服务端历史里，接收方按 `cliMid` 去重后仍会收到它。
- 存储只覆盖单聊。群聊消息和自定义消息会正常广播，但不会写入本地历史。
- 本地存储失败时，消息仍会广播，但不会确认接收或发送；发送调用返回 `Error::Storage`，接收侧通过 `protocol_error` 事件报告，消息以 `storing a received message failed` 开头。

## 构建和测试

要求 Rust 1.85 或更新版本：

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --all-features
cargo test --workspace --all-features
cargo build --release
```

动态库产物位于 `target/release/`，由 `glide-im-ffi` 生成：

| 平台 | 产物 |
| --- | --- |
| Windows MSVC | `glide_sdk_ffi.dll` 及链接导入库 |
| Linux | `libglide_sdk_ffi.so` |
| macOS | `libglide_sdk_ffi.dylib` |

库名带 `_ffi` 后缀，用来区分 C ABI 动态库和同名的 Rust crate `glide_sdk`。

手工维护的 C 头文件位于 `include/glide_sdk_ffi.h`。发布时应将动态库、头文件和本说明一起打包。Android 可使用 `cargo-ndk` 构建各 ABI 的 `.so`，加载时使用库名 `glide_sdk_ffi`；iOS 通常增加 `staticlib` crate 类型后构建 XCFramework，目前未包含这些移动端构建脚本。

## Rust 示例

```bash
GLIDE_CREDENTIAL='<后端新签发的密文>' \
GLIDE_TICKET='<目标对应的40位票据>' \
GLIDE_TO='10002' \
cargo run --package glide-im-sdk --example basic

cargo run --package glide-im-sdk --features sqlite --example full_client
```

Windows PowerShell 使用 `$env:GLIDE_CREDENTIAL`、`$env:GLIDE_TICKET` 和 `$env:GLIDE_TO` 设置相同变量。

## C ABI

```c
#include "glide_sdk_ffi.h"
#include <stdio.h>

int main(void) {
    GlideClientHandle *client = NULL;
    int status = glide_client_connect(
        "ws://127.0.0.1:8083/ws",
        "业务后端新签发的凭证",
        &client
    );
    if (status != GLIDE_OK) {
        fprintf(stderr, "connect: %s\n", glide_last_error());
        return status;
    }

    char *ack = NULL;
    status = glide_client_send_chat(
        client,
        "10002",
        "业务后端签发的40位票据",
        "10001-client-msg-001",
        1,
        "hello",
        &ack
    );
    if (status == GLIDE_OK) {
        printf("ACK: %s\n", ack);
        glide_string_free(ack);
    } else {
        fprintf(stderr, "send: %s\n", glide_last_error());
    }

    char *event = NULL;
    status = glide_client_next_event(client, 1000, &event);
    if (status == GLIDE_OK) {
        printf("event: %s\n", event);
        glide_string_free(event);
    } else if (status != GLIDE_TIMEOUT) {
        fprintf(stderr, "event: %s\n", glide_last_error());
    }

    glide_client_disconnect(client);
    glide_client_destroy(client);
    return 0;
}
```

`glide_client_connect` 保持原有行为：不使用本地存储，由应用自己调用 `glide_client_acknowledge` 确认接收。

需要本地存储和自动确认时，使用 `glide_client_connect_with_config`：

```c
const char *config = "{"
    "\"server_url\":\"wss://im.example.com/ws\","
    "\"credential\":\"<新凭证>\","
    "\"store_path\":\"glide-messages.sqlite\""
"}";
status = glide_client_connect_with_config(config, &client);
```

配置字段：`server_url` 和 `credential` 必填；`store_path` 指定 SQLite 数据库文件（库需以 `sqlite` feature 构建，默认开启）；`auto_acknowledge` 默认为真；`max_send_attempts` 默认为 3；`connect_timeout_ms` 和 `request_timeout_ms` 默认为 10000。未知字段会被拒绝。

开启存储后，可以用 `glide_client_messages` 和 `glide_client_conversations` 读取本地历史。

C ABI 的网络调用会阻塞当前线程，GUI 应用应通过工作线程调用。`glide_client_next_event` 的 `timeout_ms=0` 表示非阻塞轮询；返回 `GLIDE_TIMEOUT` 时输出指针为 `NULL`。所有由 SDK 返回的 JSON 字符串必须用 `glide_string_free` 释放，错误字符串 `glide_last_error` 则由 SDK 管理，不能释放。

事件采用 adjacently tagged JSON：

```json
{
  "event": "chat",
  "data": {
    "cliMid": "incoming-1",
    "mid": 123,
    "seq": 1,
    "from": "10002",
    "to": "10001",
    "type": 1,
    "content": "hello",
    "sendAt": 1720000000000
  }
}
```

手动确认时，对此类 `chat` 事件调用 `glide_client_acknowledge`，传入 `data` 对象的 JSON，而不是整个事件 JSON。

C ABI 不支持自动重连，因为凭证续签需要回调。连接断开后，应用应销毁客户端，取得新凭证后重新连接。

## 线程和生命周期

- 网络读取、写入和心跳由 Tokio 后台任务执行。
- 入站事件由客户端按序处理一次（存储、去重、确认），然后通过有界广播通道分发给订阅者。订阅者消费过慢会跳过旧事件，但在此之前事件已经处理完毕。
- `send_chat`/`send_group` 可并发调用，但同一个 `cliMid` 不能同时存在多个待确认请求。
- `disconnect` 或客户端析构会关闭连接，并使等待中的发送操作返回错误。
- 不在 C ABI 中执行 Rust 回调，采用事件轮询，避免跨语言回调生命周期问题。
- C ABI 捕获 Rust panic，避免 panic 穿越 FFI；日志和崩溃诊断仍应集成到宿主应用。

## 仍不提供

- 凭证和票据的签发。两者都必须由业务后端提供，SDK 不会存储它们。
- 已读回执、群成员查询、离线消息的完整闭环。
- 业务系统登录和业务后端 RPC。频道管理等 RPC 属于业务后端职责，不放入客户端 SDK。
