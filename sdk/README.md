# Glide IM Rust SDK

与仓库 `docs/服务接口文档.md` 当前 WebSocket JSON 协议对应的基础客户端 SDK。包含异步 Rust API 和供其他语言调用的阻塞式 C ABI，可构建为 `rlib` 和 `cdylib`。

## 已实现

- WebSocket 建连、接收服务端 `hello`、按服务端间隔发送心跳。
- 使用业务后端签发的 **version 2 AES-GCM 登录凭证**完成 `authenticate`。
- 单聊 `message.chat`、重发 `message.chat.resend`、群聊 `message.group`。
- 自定义即时消息 `message.cli`。
- 通过 `cli_mid` 关联并等待 `ack.message`，支持超时、票据拒绝和断线错误。
- 接收单聊、群聊、群通知、自定义消息及 `ack.notify`。
- 接收方发送 `ack.request`，明确它不是已读回执。
- 未知动作和未知字段兼容、协议错误事件、踢下线和关闭事件。
- C ABI 的登录、单聊/群聊发送、事件轮询、接收确认和资源释放。

## 暂不提供

- 自动重连、凭证自动续签和消息票据自动申请。
- 未确认消息持久化、自动重发、接收消息去重。
- 离线消息完整闭环、已读回执、群成员查询。
- 业务系统登录和业务后端 RPC。这些能力应由应用或业务后端实现。

生产使用必须在应用层持久化未确认消息，并以“发送者 + `cliMid`”去重。断线重连必须向业务后端申请**新凭证**，不能重放旧凭证。ACK 超时表示结果不确定，不代表服务端一定未收到。

## 构建和测试

要求 Rust 1.85 或更新版本：

```bash
cd sdk
cargo fmt --check
cargo test
cargo build --release
```

动态库产物位于 `target/release/`：

| 平台 | 产物 |
| --- | --- |
| Windows MSVC | `glide_sdk.dll` 及链接导入库 |
| Linux | `libglide_sdk.so` |
| macOS | `libglide_sdk.dylib` |

手工维护的 C 头文件位于 `include/glide_sdk.h`。发布时应将动态库、头文件和本说明一起打包。Android 可使用 `cargo-ndk` 构建各 ABI 的 `.so`；iOS 通常增加 `staticlib` crate 类型后构建 XCFramework，首版未包含这些移动端构建脚本。

## Rust 使用

```rust
use glide_sdk::{ClientConfig, Event, GlideClient, OutgoingMessage};

#[tokio::main]
async fn main() -> glide_sdk::Result<()> {
    // credential 和 ticket 都来自业务后端，不在客户端计算。
    let config = ClientConfig::new("ws://127.0.0.1:8083/ws", credential);
    let client = GlideClient::connect(config).await?;
    let mut events = client.subscribe();

    let message = OutgoingMessage::with_id(
        "10001-client-msg-001",
        1,
        "hello",
    );
    let ack = client
        .send_chat("10002", ticket, message)
        .await?;
    println!("server message id: {}", ack.mid);

    while let Ok(event) = events.recv().await {
        match event {
            Event::Chat(chat) => {
                println!("{}: {}", chat.from, chat.content);
                client.acknowledge(&chat).await?;
            }
            Event::Delivered(ack) => {
                println!("peer received: {}", ack.client_message_id);
            }
            Event::ConnectionClosed(_) => break,
            _ => {}
        }
    }
    Ok(())
}
```

可运行示例使用环境变量：

```bash
GLIDE_CREDENTIAL='<后端新签发的密文>' \
GLIDE_TICKET='<目标对应的40位票据>' \
GLIDE_TO='10002' \
cargo run --example basic
```

Windows PowerShell 使用 `$env:GLIDE_CREDENTIAL`、`$env:GLIDE_TICKET` 和 `$env:GLIDE_TO` 设置相同变量。

## C ABI 使用

```c
#include "glide_sdk.h"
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

对此类 `chat` 事件调用 `glide_client_acknowledge` 时，传入 `data` 对象的 JSON，而不是整个事件 JSON。

## 线程和生命周期

- Rust `GlideClient` 的网络读取、写入和心跳由 Tokio 后台任务执行。
- `subscribe` 使用有界广播通道；消费过慢会丢失旧事件。可靠消息应用应及时消费并持久化。
- `send_chat`/`send_group` 可并发调用，但同一个 `cliMid` 不能同时存在多个待确认请求。
- `disconnect` 或客户端析构会关闭连接，并使等待中的发送操作返回错误。
- 不在 C ABI 中执行 Rust 回调，首版采用事件轮询，避免跨语言回调生命周期问题。
- C ABI 捕获 Rust panic，避免 panic 穿越 FFI；日志和崩溃诊断仍应集成到宿主应用。
