# Changelog · keepHealth-server

## 迭代 1–8（后端稳健性与安全加固）

1. **API 限流与请求体防护**：按调用方令牌哈希的令牌桶限流，`X-Urgent: 1` 紧急直通，`MAX_BODY_BYTES` 请求体上限。
2. **结构化日志与请求追踪**：`X-Request-ID` 贯穿请求链路，JSON 访问日志自动脱敏令牌与 IP；兼容 WebSocket 升级。
3. **幂等键与 002 迁移**：`commands.idempotency_key`、`events.idempotency_key` 唯一索引；`alerts.severity`、`resolved_by`、`updated_at` 及状态 CHECK 约束。
4. **SOS 撤回与告警分级**：`cancelSos` 自动解除同家庭未处理 SOS 告警并广播 `alert_resolved`；告警分级升级。
5. **指令 TTL 与队列清理**：离线过期指令自动标记为 `expired`，启动与周期清理。
6. **Prometheus 指标**：`GET /metrics` 输出请求、限流、WebSocket 连接/背压、指令/遥测/告警、幂等命中与数据库状态。
7. **数据库启动等待与重试**：指数退避等待 PostgreSQL 就绪并重试瞬时故障。
8. **家庭隔离与 WS 权限加固**：设备令牌强制绑定 family/device 作用域，App 端 WS 必须声明 `familyId` 与合法角色，禁止跨家庭遥测/ACK/回执。

## 迭代 19–20（收口）

- 修正 `CORS` 允许头，补齐 `Idempotency-Key`、`X-Urgent`、`X-Request-ID`，保证 Flutter Web 端预检通过。
- 新增 `scripts/verify_all.sh` 三仓一键验证脚本与 `internal/config/config_test.go`。
- 真实 PostgreSQL 16 上通过 `-tags=integration -race` 集成测试。
