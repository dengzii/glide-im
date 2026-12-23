# Glide IM Go 压测工具

`loadtest` 复用当前项目的登录凭证、消息票据和 JSON 协议实现，对单聊长连接进行闭环压测。

## 能力

- 批量生成每连接独立、不可重放的 version 2 登录凭证。
- 按用户两两配对，双方同时发送消息并互相接收。
- 连接爬坡、并发建连、每客户端目标发送速率、心跳和空闲连接测试。
- 分别统计服务端 `ack.message`、对端消息投递和 `ack.notify` 延迟。
- 接收端校验发送者、目标和内容后自动发送 `ack.request`。
- 统计超时、发送错误、重复消息、异常消息、重复 MID 和未完成消息。
- 输出控制台摘要及可选 JSON 报告。
- 不自动重连、不自动重发，避免放大结果不确定的请求。

## 构建

从仓库根目录执行：

```bash
go build -o build/loadtest ./cmd/loadtest
go test -race ./cmd/loadtest
```

Windows 可将输出改为 `build/loadtest.exe`。

## 最小运行

推荐通过环境变量提供密钥，避免出现在进程参数和 shell 历史中：

```bash
export GLIDE_SECRET_KEY='实际 SecretKey'
go run ./cmd/loadtest \
  -url ws://192.168.0.45:8083/ws \
  -users 2 \
  -rate 2 \
  -duration 10s \
  -output loadtest-result.json
```

PowerShell：

```powershell
$env:GLIDE_SECRET_KEY='实际 SecretKey'
go run ./cmd/loadtest -users 2 -rate 2 -duration 10s -output loadtest-result.json
```

## 常用参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `-url` | `ws://192.168.0.45:8083/ws` | 测试服 WebSocket 地址 |
| `-users` | `2` | 总用户数，必须为偶数 |
| `-uid-base` | `900000` | 首个数字 UID，避免与真实用户冲突 |
| `-rate` | `1` | 每个客户端每秒尝试发送的消息数；`0` 为纯空闲连接 |
| `-duration` | `30s` | 发消息阶段持续时间 |
| `-connect-ramp` | `2s` | 将全部连接启动时间均匀分布到该时间段 |
| `-connect-concurrency` | `20` | 最大同时建连/认证数 |
| `-message-size` | `64` | 每条消息内容的字节数 |
| `-ack-timeout` | `10s` | 单条消息等待服务端 ACK 的超时 |
| `-drain-timeout` | `10s` | 停止发送后等待投递和接收确认的时间 |
| `-auto-ack` | `true` | 校验消息后自动发送 `ack.request` |
| `-report-interval` | `5s` | 进度输出间隔，`0` 关闭 |
| `-output` | 空 | JSON 报告输出路径 |
| `-max-error-samples` | `10` | 最多保留的错误样本数 |

完整参数：

```bash
go run ./cmd/loadtest -h
```

## 负载模型

用户按顺序两两配对：

```text
uid-base + 0 ↔ uid-base + 1
uid-base + 2 ↔ uid-base + 3
...
```

所有在线用户都会发送。因此目标上行速率为：

```text
目标总 RPS = users × rate
```

工具采用闭环发送：每个客户端按 ticker 触发发送，但会等待当前消息的服务端 ACK。ACK 较慢时，该客户端实际速率会低于 `-rate`，报告中的实际速率以成功写出的消息数除以发送及收尾耗时计算。它不会通过无限创建 goroutine 来强行达到目标 RPS。

一对用户中只要有一个连接失败，这一对都不会进入消息压测，避免把离线投递误当成正常在线收发。

## 指标解释

- `sent`：成功写入 WebSocket 的消息数，不代表服务端已接受。
- `send_canceled`：停止发送时已经写出、但发送循环尚未等到服务端 ACK 的消息数；它们会继续进入 drain，不等于发送失败。
- `ack`：收到 `ack.message` 的数量，按 `cli_mid` 匹配。
- `received`：配对接收端收到且按“发送者 + cliMid”去重后的消息数。
- `delivered`：发送方收到 `ack.notify` 的数量，不是已读回执。
- `outstanding`：停止发送并完成 drain 后仍未完成完整确认链路的消息数。
- `duplicate_mid`：非零 MID 重复出现的次数。当前测试服如果所有消息返回同一个 MID，该值会快速增长。
- `ack_p99`：从发起发送到收到服务端 ACK 的直方图近似 P99。
- `delivery_p99`：从发起发送到对端收到消息的直方图近似 P99。

延迟使用固定桶直方图，分位数是对应桶的上界，不是全样本精确值。为支持重复消息和 MID 检查，工具会保存测试期间的消息 ID；超长、高吞吐测试需要关注压测进程自身内存。

JSON 中 `duration_ns`、配置里的 `*_ns` 使用纳秒，延迟报告中的 `*_ms` 使用毫秒。报告不包含 SecretKey、完整凭证、消息票据或消息内容。

## 建议压测顺序

```bash
# 双向冒烟
go run ./cmd/loadtest -users 2 -rate 2 -duration 10s

# 小规模基准
go run ./cmd/loadtest -users 100 -rate 1 -duration 5m -connect-ramp 20s

# 空闲连接与心跳
go run ./cmd/loadtest -users 100 -rate 0 -duration 5m -connect-ramp 20s
```

逐步增加用户数或速率，每次只改变一个变量，同时监控压测机和服务端资源。不要把默认小规模参数直接解释成服务容量上限。
