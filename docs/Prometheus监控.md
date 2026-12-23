# Glide IM Prometheus 监控

服务端通过独立 HTTP 端口暴露 `/metrics`。除了 Glide 自定义指标，Prometheus 默认 registry 还包含 Go runtime 和进程 collector，可采集 goroutine、GC、堆内存、CPU、RSS 和文件描述符等指标。

## 1. 配置

普通本地运行：

```toml
[Metrics]
Enabled = true
Addr = "127.0.0.1"
Port = 9090
```

配置文件中缺少 `[Metrics]` 时，默认等价于以上配置。`Enabled=false` 只关闭 metrics HTTP 服务，进程内插桩仍然保留。

检查接口：

```bash
curl http://127.0.0.1:9090/metrics
```

指标接口没有认证，不应直接暴露到公网。远程测试服可通过 SSH 隧道访问：

```bash
ssh -L 9090:127.0.0.1:9090 user@192.168.0.45
curl http://127.0.0.1:9090/metrics
```

Docker 示例配置在容器内监听 `0.0.0.0:9090`，`docker-compose.yml` 仅将宿主机回环地址 `127.0.0.1:9090` 映射到容器。与 IM 位于同一 Docker 网络的 Prometheus 也可直接抓取 `im:9090`。

## 2. Prometheus 抓取配置

```yaml
scrape_configs:
  - job_name: glide-im
    scrape_interval: 15s
    static_configs:
      - targets:
          - 192.168.0.45:9090
        labels:
          instance: glide-test
```

仅当测试服的 9090 已对 Prometheus 所在内网安全开放时才能直接抓取；否则使用 SSH 隧道、内网代理或调整监听和防火墙规则。

## 3. Glide 指标

| 指标 | 类型/标签 | 含义 |
| --- | --- | --- |
| `glide_connections` | Gauge：`state` | 当前 `temporary` / `authenticated` 连接数 |
| `glide_connections_total` | Counter：`event,state` | 连接打开、关闭事件 |
| `glide_auth_total` | Counter：`result` | 成功、格式错误、过期、重放和失败认证数 |
| `glide_auth_duration_seconds` | Histogram：`result` | 认证处理耗时 |
| `glide_messages_total` | Counter：`direction,action` | 成功读取/写出的 WebSocket 消息数 |
| `glide_handler_duration_seconds` | Histogram：`action,result` | 工作池中消息 handler 的执行耗时 |
| `glide_handler_errors_total` | Counter：`action` | handler 返回或提交的错误 |
| `glide_worker_pool_rejections_total` | Counter | 非阻塞工作池拒绝的消息任务数 |
| `glide_outbound_queue_messages` | Gauge | 所有连接当前待写出的聚合消息数 |
| `glide_outbound_enqueue_total` | Counter：`result` | 入队成功、队列满、连接关闭拒绝数 |
| `glide_websocket_errors_total` | Counter：`operation,kind` | 读取、写出、编码和 I/O 错误 |
| `glide_heartbeat_timeouts_total` | Counter | 心跳丢失超过上限导致的关闭数 |
| `glide_kickouts_total` | Counter | 重复登录导致的旧连接踢出数 |
| `glide_store_duration_seconds` | Histogram：`backend,operation,result` | Idle/MySQL/Kafka 存储调用耗时 |

存储操作包括：

- `store_message`
- `store_offline`
- `next_segment_sequence`
- `store_channel_message`

`backend=idle` 表示未开启消息历史存储，此时存储耗时不代表 MySQL 或 Kafka 性能。

## 4. 标签约束

`action` 仅允许当前协议白名单，客户端发送的其他 action 统一归入 `unknown`。不要在指标标签中加入：

- UID、设备 ID、连接 ID
- `cliMid`、MID、频道 ID
- 完整错误字符串
- 凭证、票据、密钥或消息内容

这些字段会造成高基数、内存膨胀或敏感信息泄露。需要定位单个用户或消息时应使用受控日志，而不是 Prometheus 标签。

## 5. 常用 PromQL

当前连接数：

```promql
sum by (state) (glide_connections)
```

建连速率：

```promql
sum(rate(glide_connections_total{event="opened"}[5m]))
```

认证成功率：

```promql
sum(rate(glide_auth_total{result="success"}[5m]))
/
clamp_min(sum(rate(glide_auth_total[5m])), 1e-9)
```

按动作统计上行消息速率：

```promql
sum by (action) (rate(glide_messages_total{direction="in"}[5m]))
```

消息 handler P99：

```promql
histogram_quantile(
  0.99,
  sum by (le, action) (
    rate(glide_handler_duration_seconds_bucket[5m])
  )
)
```

存储操作 P99：

```promql
histogram_quantile(
  0.99,
  sum by (le, backend, operation) (
    rate(glide_store_duration_seconds_bucket[5m])
  )
)
```

写出队列满速率：

```promql
sum(rate(glide_outbound_enqueue_total{result="full"}[5m]))
```

工作池拒绝速率：

```promql
rate(glide_worker_pool_rejections_total[5m])
```

当前聚合写出队列：

```promql
glide_outbound_queue_messages
```

Go runtime 与进程：

```promql
go_goroutines
go_memstats_heap_inuse_bytes
rate(go_gc_duration_seconds_count[5m])
process_resident_memory_bytes
rate(process_cpu_seconds_total[5m])
process_open_fds
process_max_fds
```

## 6. 告警建议

优先为以下情况配置告警：

- `glide_outbound_enqueue_total{result="full"}` 持续增长
- `glide_worker_pool_rejections_total` 持续增长
- handler 或 store P99 超过业务 SLO
- 认证失败比例异常上升
- WebSocket I/O 错误或心跳超时突然增加
- `go_goroutines`、Heap 或 RSS 在压测结束后仍持续增长
- `process_open_fds / process_max_fds` 接近上限
- 进程重启或 `/metrics` 抓取失败

压测时应将 `cmd/loadtest` 的并发、速率和 JSON 报告时间点与 Grafana 对齐。客户端 ACK 延迟、服务端 handler 延迟、写出队列和存储延迟需要联合判断，不能仅根据单个指标定位瓶颈。
