# keepHealth-server · 康伴养老助手远端后端服务

基于 **Go 1.21** 标准库 + `gorilla/websocket` + `lib/pq` 构建的远端服务，持久化使用 **PostgreSQL 16**。为 [keepHealth](https://github.com/YJMQN/keepHealth)（Flutter 手机端三/四角色）与 [keepHealth-lot](https://github.com/YJMQN/keepHealth-lot)（物联网终端 + 华为手环/手表 ArkTS 应用）提供设备接入、实时指令通道、健康数据同步、SOS 告警与远端推送网桥。

## 核心能力

- **PostgreSQL 持久化**：设备、指令、遥测事件、消息与告警 5 张表，JSONB 指令载荷、按 `familyId` 建立索引；启动时自动执行幂等 SQL 迁移（[internal/store/migrations](internal/store/migrations)），服务重启后设备自动离线、已投递未回执指令重新排队。
- **设备接入与令牌管理**：终端注册后下发 `deviceToken`，支持轮换与解绑；`GetDeviceByToken` 走唯一索引查询。
- **统一意图指令总线**：16 类意图与 `IotIntent` 完全对齐，支持手机端/医生端/系统下发给手表、手环、音箱、养老屏。
- **WebSocket 实时长连接**：按 `familyId` 隔离广播，心跳 Ping/Pong、背压保护、设备上下线感知；终端可直接通过 WS 上报 `ack` 与 `telemetry`。
- **健康数据与告警**：血压/血糖/心率/步数/体重等遥测入库；`kind=sos` 与 `kind=fall` 自动升级为家庭告警，并回调远端推送网桥（可对接华为 Push Kit / FCM / APNs）。
- **亲情留言与医嘱 TTS**：`tts=true` 的消息同时生成终端播报指令，离线设备稍后拉取执行。

## 快速启动

```bash
# 1. 启动 PostgreSQL（也可使用已有实例）
cd deploy && docker compose up -d postgres && cd ..

# 2. 启动服务（首次启动自动建表）
DATABASE_URL='postgres://kangban:kangban@localhost:5432/keephealth?sslmode=disable' \
API_TOKEN=kangban-demo-token \
go run ./cmd/server
```

监听 `:8081`；启动时若无法连接 PostgreSQL 会快速失败，运行期数据库异常时 `GET /healthz` 返回 `503` 与 `database` 错误详情。

Docker Compose 一键启动 PostgreSQL + 服务：

```bash
cd deploy && cp .env.example .env && docker compose up -d --build
```

环境变量：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `PORT` | `:8081` | 监听地址 |
| `DATABASE_URL` | `postgres://kangban:kangban@localhost:5432/keephealth?sslmode=disable` | PostgreSQL 连接串（支持 `sslmode=require`） |
| `DB_MAX_OPEN_CONNS` | `20` | 最大打开连接数 |
| `DB_MAX_IDLE_CONNS` | `5` | 最大空闲连接数 |
| `DB_CONN_MAX_LIFETIME_SEC` | `1800` | 连接最大存活秒数 |
| `DB_CONNECT_TIMEOUT_SEC` / `DB_RETRY_BACKOFF_MS` | `30` / `200` | 启动等待数据库就绪与瞬时故障退避重试 |
| `API_TOKEN` | `kangban-demo-token` | 手机端/后台访问令牌（生产必改） |
| `CORS_ORIGIN` | `*` | 浏览器跨域来源（允许 `Idempotency-Key`、`X-Urgent`、`X-Request-ID` 等协议头） |
| `PUSH_WEBHOOK_URL` | 空 | 告警推送网桥地址；为空时仅写日志 |
| `PUSH_WEBHOOK_TOKEN` | 空 | 推送网桥 Bearer 令牌 |
| `PING_INTERVAL_SEC` | `25` | WebSocket 心跳间隔 |
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | `20` / `40` | 按调用方身份限流（紧急指令 `X-Urgent: 1` 直通） |
| `MAX_BODY_BYTES` | `1048576` | 请求体上限 |
| `COMMAND_TTL_SEC` / `CLEANUP_INTERVAL_SEC` | `86400` / `300` | 离线指令过期时间与清理周期 |

## 可观测性与健壮性

- `GET /healthz` 返回数据库连通状态；`GET /metrics` 输出 Prometheus 文本指标（请求数、限流、WebSocket 连接与背压丢弃、指令/遥测/告警计数、数据库状态）。
- 所有请求注入 `X-Request-ID` 并输出 JSON 结构化访问日志（自动脱敏令牌与 IP）。
- `Idempotency-Key` 对指令下发与遥测上报幂等去重；`cancelSos` 自动解除同家庭未处理 SOS 告警。
- 设备令牌强制绑定家庭与设备作用域，WebSocket 手机端必须声明 `familyId`，禁止跨家庭广播与回执。

## 数据库结构

| 表 | 说明 | 关键索引 |
|---|---|---|
| `devices` | 终端注册信息、在线状态、令牌与设置 | `token` 唯一、`(family_id, created_at)` |
| `commands` | 指令队列与回执，`payload` 为 JSONB | `(family_id, device_id, status, created_at DESC)` |
| `events` | 健康与事件遥测 | `(family_id, device_id, recorded_at DESC)`、`(metric, kind, recorded_at DESC)` |
| `messages` | 家庭成员/医生留言与 TTS 标记 | `(family_id, created_at DESC)` |
| `alerts` | SOS/跌倒/异常告警与解除时间 | `(family_id, status, created_at DESC)` |
| `schema_migrations` | 已执行的幂等迁移版本 | 主键 `version` |

`store.Repository` 抽象使 API 层与具体存储解耦：生产使用 `PostgresStore`，单元测试默认使用无外部依赖的 `MemoryStore`。

## 验证

```bash
go vet ./...
go build ./...
go test ./... -count=1 -race                          # 单元测试（内存 Store）
TEST_DATABASE_URL='postgres://...' make test-integration  # PostgreSQL 真实集成测试

# 三仓一键验证（与另外两个仓库同目录时可用；设置 TEST_DATABASE_URL 则额外执行集成测试）
bash scripts/verify_all.sh
```

已覆盖：认证与令牌轮换、设备生命周期、指令下发与回执、遥测与 SOS/跌倒告警、远程留言转 TTS、WebSocket 实时收发与离线补发、家庭隔离广播、限流与请求追踪、幂等去重、告警撤回、TTL 过期、Prometheus 指标、重试与跨家庭权限隔离；集成测试额外覆盖 PostgreSQL 迁移幂等、JSONB 载荷、事务更新、重启恢复与家庭隔离。

完整接口见 [docs/API.md](docs/API.md)。

## 生产边界

- 默认 `API_TOKEN` 与 Compose 示例数据库密码仅用于本地体验；上线前应通过密钥管理注入高强度凭据，为 PostgreSQL 启用 HTTPS/SSL 连接（`sslmode=require`）并配置定时备份。
- 推送网桥负责与华为 Push Kit / FCM / APNs 对接，本服务只发出标准化告警事件，不持有厂商凭据。
