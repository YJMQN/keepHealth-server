# keepHealth-server · 康伴养老助手远端后端服务

基于 **Go 1.21** 标准库 + `gorilla/websocket` 构建的远端服务，为 [keepHealth](https://github.com/YJMQN/keepHealth)（Flutter 手机端三/四角色）与 [keepHealth-lot](https://github.com/YJMQN/keepHealth-lot)（物联网终端 + 华为手环/手表 ArkTS 应用）提供设备接入、实时指令通道、健康数据同步、SOS 告警与远端推送网桥。

## 核心能力

- **设备接入与令牌管理**：终端注册后下发 `deviceToken`，支持轮换与解绑；重启后在线状态自动失效，待执行指令在重连时补发。
- **统一意图指令总线**：16 类意图与 `IotIntent` 完全对齐，支持手机端/医生端/系统下发给手表、手环、音箱、养老屏。
- **WebSocket 实时长连接**：按 `familyId` 隔离广播，心跳 Ping/Pong、背压保护、设备上下线感知；终端可直接通过 WS 上报 `ack` 与 `telemetry`。
- **健康数据与告警**：血压/血糖/心率/步数/体重等遥测落盘；`kind=sos` 与 `kind=fall` 自动升级为家庭告警，并回调远端推送网桥（可对接华为 Push Kit / FCM / APNs）。
- **亲情留言与医嘱 TTS**：`tts=true` 的消息同时生成终端播报指令，离线设备稍后拉取执行。
- **零外部基础设施**：默认 JSON 原子落盘（单文件 `data/state.json`），Docker 一键部署；`Store` 接口可平滑替换为 SQLite / PostgreSQL。

## 快速启动

```bash
go run ./cmd/server
# 默认监听 :8081，API_TOKEN=kangban-demo-token，数据写入 ./data
```

环境变量：

| 变量 | 默认值 | 说明 |
|---|---|---|
| `PORT` | `:8081` | 监听地址 |
| `DATA_DIR` | `./data` | 数据持久化目录 |
| `API_TOKEN` | `kangban-demo-token` | 手机端/后台访问令牌（生产必改） |
| `CORS_ORIGIN` | `*` | 浏览器跨域来源 |
| `PUSH_WEBHOOK_URL` | 空 | 告警推送网桥地址；为空时仅写日志 |
| `PUSH_WEBHOOK_TOKEN` | 空 | 推送网桥 Bearer 令牌 |
| `PING_INTERVAL_SEC` | `25` | WebSocket 心跳间隔 |

Docker Compose：

```bash
cd deploy && docker compose up -d --build
```

## 验证

```bash
go vet ./...
go test ./... -count=1 -race
```

已覆盖：认证与令牌轮换、设备生命周期、指令下发与回执、遥测与 SOS/跌倒告警、远程留言转 TTS、WebSocket 实时收发与离线补发、家庭隔离广播。

完整接口见 [docs/API.md](docs/API.md)。

## 生产边界

- 默认 `API_TOKEN` 仅用于本地体验；上线前应通过密钥管理注入高强度令牌，并启用 HTTPS/WSS 与反向代理限流。
- 单文件 JSON 存储适合单实例原型；多设备高并发场景建议替换为关系型数据库并增加消息去重与指数退避重试。
- 推送网桥负责与华为 Push Kit / FCM / APNs 对接，本服务只发出标准化告警事件，不持有厂商凭据。
