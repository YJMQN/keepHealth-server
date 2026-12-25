# keepHealth-server API 协议（v1）

与 [keepHealth-lot](https://github.com/YJMQN/keepHealth-lot)（鸿蒙手表/手环 + Dart 终端模块）及 [keepHealth](https://github.com/YJMQN/keepHealth)（Flutter 手机端）共用的远端协议。

## 持久化

所有数据持久化于 PostgreSQL（服务启动时自动执行幂等迁移），按 `familyId` 隔离；设备、指令、遥测、留言、告警分别对应 `devices`、`commands`、`events`、`messages`、`alerts` 表。重启后设备在线状态自动清空，未回执的 `delivered` 指令重新排队等待补发。

## 认证

| 场景 | 请求头 / 参数 | 说明 |
|---|---|---|
| 手机端 / 后台 / 医生端 | `X-API-Token: <API_TOKEN>` | 环境变量 `API_TOKEN`，支持 `Authorization: Bearer <token>` |
| 幂等去重 | `Idempotency-Key: <key>` | 指令与遥测重放去重，重复请求返回 `200` 与 `deduplicated: true` |
| 紧急直通 | `X-Urgent: 1` | 紧急呼救请求绕过速率限制 |
| 物联网终端（设备身份） | `X-Device-Token: <deviceToken>` | 注册设备时下发，可在 `/api/v1/devices/rotate-token` 轮换 |
| WebSocket 设备连接 | `?token=<deviceToken>` | 自动绑定 `familyId`、`deviceId` |
| WebSocket 手机端连接 | `?apiToken=<API_TOKEN>&role=child&familyId=...` | role 支持 `elder/child/doctor/iot` |

## REST 接口

| 方法与路径 | 说明 |
|---|---|
| `GET /healthz` | 健康检查，返回在线 WebSocket 连接数与 PostgreSQL 连通状态（运行期数据库异常时 `503`） |
| `GET /metrics` | Prometheus 文本指标（请求/限流/WS/指令/遥测/告警/数据库） |
| `GET /api/v1/protocol` | 返回合法意图列表与 WS 信封类型，供客户端自检 |
| `POST /api/v1/auth/device` | 注册/绑定终端，入参 `{familyId,name,model,platform}`，返回 `{device,token}` |
| `GET /api/v1/devices?familyId=` | 设备列表（不返回令牌） |
| `PATCH /api/v1/devices/{id}` | 修改 `name`、`dnd`、`voiceReplies`、`battery`、`online` |
| `DELETE /api/v1/devices/{id}` | 解绑设备 |
| `POST /api/v1/devices/rotate-token` | 轮换设备令牌 |
| `POST /api/v1/commands` | 下发指令 `{familyId,deviceId?,intent,source,text,payload}` |
| `GET /api/v1/commands?familyId=&deviceId=&status=&limit=` | 查询指令历史与待执行队列 |
| `POST /api/v1/commands/{id}/ack` | 终端回执 `{status,replyText,payload}`，接受 `X-Device-Token` |
| `POST /api/v1/telemetry` | 上报遥测 `{familyId?,deviceId?,kind,metric,value,value2,unit,note}`；`kind=sos|fall` 自动生成告警并触发推送 |
| `GET /api/v1/health?familyId=&deviceId=&metric=&limit=` | 查询健康与事件历史 |
| `POST /api/v1/messages` | 发送留言 `{familyId,fromRole,title,body,tts,deviceId?}`；`tts=true` 同时生成 `tts` 指令 |
| `GET /api/v1/messages?familyId=&limit=` | 消息列表 |
| `PATCH /api/v1/messages/{id}/read` | 标记已读 |
| `GET /api/v1/alerts?familyId=&status=` | 查询告警 |
| `POST /api/v1/alerts/{id}/resolve` | 解除告警 |
| `GET /api/v1/ws?...` | WebSocket 实时通道 |

## 意图枚举（与 `IotIntent` 一致）

`sos`、`cancelSos`、`checkIn`、`medSummary`、`medTaken`、`measureBp`、`measureSugar`、`measureWeight`、`callChild`、`healthQuery`、`doctorAdvice`、`fallOn`、`fallOff`、`aiQuestion`、`tts`、`sync`、`unknown`。

## WebSocket 信封

```json
{"type":"command","payload":{"id":"cmd-...","intent":"sos","source":"hardware","text":"一键呼救","status":"delivered"},"ts":"2026-12-24T10:00:00Z"}
```

> WebSocket 手机端连接必须携带 `familyId` 与合法 `role`（`elder/child/doctor/iot`），设备令牌自动绑定所属家庭，跨家庭遥测与回执会被拒绝。

支持类型：`hello`（握手与离线指令补发）、`command`（下发指令）、`ack`（执行回执）、`telemetry`（终端上报）、`message`（留言）、`alert`（告警）、`ping`/`pong`（心跳）、`error`。

## 示例

```bash
# 注册华为手表
curl -X POST http://localhost:8081/api/v1/auth/device \
  -H 'X-API-Token: kangban-demo-token' -H 'Content-Type: application/json' \
  -d '{"familyId":"fam-1","name":"妈妈的华为手表","model":"watch","platform":"harmonyos"}'

# 下发报平安指令
curl -X POST http://localhost:8081/api/v1/commands \
  -H 'X-API-Token: kangban-demo-token' -H 'Content-Type: application/json' \
  -d '{"familyId":"fam-1","intent":"checkIn","source":"child","text":"一键报平安"}'

# 子女远程喊话（自动生成终端 TTS 指令）
curl -X POST http://localhost:8081/api/v1/messages \
  -H 'X-API-Token: kangban-demo-token' -H 'Content-Type: application/json' \
  -d '{"familyId":"fam-1","fromRole":"child","title":"亲情留言","body":"妈，记得按时吃药","tts":true}'
```
