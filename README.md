# 多租户日志分析与告警平台

一个面向 SaaS 和内部平台的轻量日志分析系统，提供日志接入、持久化、异步聚合、告警规则、日志查询和 Prometheus 指标。

```text
应用服务 -> 接入 API -> SQLite 原始日志
                    |-> 聚合任务队列
                              |
                              v
                        聚合 Worker
                              |-- 分钟级统计
                              |-- 告警规则计算
                              +-- 告警事件
```

API 接收日志后只保证原始日志和聚合任务已经写入事务。分钟级统计和告警由后台 Worker 异步完成，因此接入路径更短，聚合失败也可以通过队列重试。

## 解决的问题

业务系统排障时常见三个问题：日志散落在不同服务中、查询缺少租户隔离、告警规则和日志存储没有一致的处理链路。本项目把日志接入、聚合和告警放到统一平台中，并用数据库事务保证“原始日志”和“待聚合任务”同时落库。

## 核心能力

- 多租户 API Key 鉴权和日志流隔离
- 批量日志接入，支持每条日志幂等键
- SQLite WAL 持久化原始日志和聚合任务
- 聚合 Worker 租约领取任务，避免多个 Worker 重复处理
- 分钟级日志统计，按服务和级别聚合
- 告警规则：服务、级别、阈值和时间窗口
- 告警事件去重，同一规则同一分钟只产生一次告警
- 租户级固定窗口限流
- 请求体大小限制、审计日志和 Prometheus 指标
- Docker Compose 分离 API 和 Worker

## 环境要求

- Node.js 24+
- 或 Docker / Docker Compose

项目使用 Node.js 内置 HTTP、SQLite 和测试模块，无第三方运行时依赖。

## 本地运行

```powershell
npm test
npm run test:load
npm start
```

另开终端启动聚合 Worker：

```powershell
npm run worker
```

服务默认监听 `http://localhost:8798`。

## 快速使用

### 1. 创建租户

```powershell
curl.exe -X POST http://localhost:8798/admin/tenants `
  -H "Authorization: Bearer local-admin-token" `
  -H "Content-Type: application/json" `
  -d '{"name":"订单平台"}'
```

响应中的 `apiKey` 只展示一次，应当安全保存。

### 2. 创建日志流

```powershell
curl.exe -X POST http://localhost:8798/v1/streams `
  -H "X-API-Key: log_xxx" `
  -H "Content-Type: application/json" `
  -d '{"name":"production","retentionDays":7}'
```

### 3. 写入日志

```powershell
curl.exe -X POST http://localhost:8798/v1/streams/production/logs `
  -H "X-API-Key: log_xxx" `
  -H "Content-Type: application/json" `
  -d '{"logs":[{"id":"order-1001-error","timestamp":"2026-08-27T09:00:00.000Z","level":"error","service":"checkout","message":"支付失败","attrs":{"orderId":"1001"}}]}'
```

同一租户、同一日志流、同一 `id` 重复写入时不会产生重复日志，也不会重复创建聚合任务。

### 4. 创建告警规则

```powershell
curl.exe -X POST http://localhost:8798/v1/streams/production/alert-rules `
  -H "X-API-Key: log_xxx" `
  -H "Content-Type: application/json" `
  -d '{"name":"checkout错误突增","service":"checkout","level":"error","threshold":5,"windowMinutes":1}'
```

### 5. 查询日志、聚合和告警

```powershell
curl.exe "http://localhost:8798/v1/streams/production/logs?level=error&service=checkout&limit=50" `
  -H "X-API-Key: log_xxx"

curl.exe "http://localhost:8798/v1/streams/production/rollups" `
  -H "X-API-Key: log_xxx"

curl.exe "http://localhost:8798/v1/streams/production/alerts" `
  -H "X-API-Key: log_xxx"
```

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/health` | 健康检查 |
| `GET` | `/metrics` | Prometheus 指标 |
| `POST` | `/admin/tenants` | 创建租户，需要管理员令牌 |
| `POST` | `/v1/streams` | 创建日志流 |
| `GET` | `/v1/streams` | 查询日志流 |
| `POST` | `/v1/streams/:name/logs` | 批量写入日志 |
| `GET` | `/v1/streams/:name/logs` | 查询原始日志 |
| `GET` | `/v1/streams/:name/rollups` | 查询分钟聚合 |
| `POST` | `/v1/streams/:name/alert-rules` | 创建告警规则 |
| `GET` | `/v1/streams/:name/alert-rules` | 查询告警规则 |
| `GET` | `/v1/streams/:name/alerts` | 查询告警事件 |

## 配置项

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PORT` | `8798` | API 端口 |
| `DATABASE_PATH` | `data/logs.db` | SQLite 文件 |
| `ADMIN_TOKEN` | `local-admin-token` | 管理员令牌 |
| `RATE_LIMIT_PER_MINUTE` | `600` | 每租户每分钟请求数 |
| `MAX_PAYLOAD_BYTES` | `524288` | 最大请求体 |
| `MAX_BATCH_SIZE` | `200` | 单次最大日志条数 |
| `WORKER_BATCH_SIZE` | `100` | Worker 单次领取任务数 |
| `WORKER_POLL_MS` | `500` | Worker 空闲轮询间隔 |
| `WORKER_LEASE_MS` | `30000` | 聚合任务租约时间 |

## Docker

```powershell
docker compose up --build
```

生产环境必须修改 `ADMIN_TOKEN`，通过 HTTPS 接入日志，并根据流量将 SQLite 替换为 PostgreSQL 或 ClickHouse。

## 验证

```powershell
npm test
npm run test:load
```

测试覆盖幂等写入、租户隔离、异步聚合、告警触发、Worker 租约互斥和限流。负载脚本并发写入 500 条日志，并立即运行聚合 Worker 验证统计链路。

详细设计见 [架构文档](docs/architecture.md)。
