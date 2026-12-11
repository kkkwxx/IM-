# M4 群聊设计

> 状态：用户已确认核心边界，待计划审阅。本文只描述 M4 群聊，不包含 presence/typing、准入限流、压测与 M5 人机混聊。

## 1. 意图与背景

在现有 gateway + logic 消息内核上增加小群聊能力，群规模上限 500 人。群聊复用已经验证的可靠性模型：先落库拿 seq，推送只是通知，客户端凭水位 SYNC 兜底。

M4 群聊优先保证权限边界清晰、消息不丢、扩展现有内核，而不是追求完整企业 IM 的群管理功能。

## 2. 目标

- 支持创建群、查看群信息、查看成员、列出我加入的群。
- 群主可以改名、拉人、踢人、解散；普通成员可以退群。
- 群主不能退群，只能解散。
- 新成员可以查看入群前的全部历史消息。
- 退群或被踢后立即失去服务端读、写、推送权限。
- 解散后群变为只读归档：原成员可继续查看历史，不能发消息，所有管理操作冻结。
- 群消息与单聊共用 `messages` 表，按 `conv_id = g:{groupID}` 区分。
- 实时推送复用 Redis 路由表与定向 Pub/Sub，不引入按群 Redis 频道。

## 3. 非目标

- 多管理员、角色权限、群主权限转移：M5 之后再优化。
- 客户端有限缓存、向后历史分页、服务端消息保留/定时清理：本期不做，仅作为企业演进方向。
- 已读回执、撤回、消息搜索、富媒体、万人群。
- 客户端直接订阅 Redis。
- 严格撤销已经写入客户端本地缓存或已经进入 socket 的在途帧。

## 4. 已确认的产品规则

| 场景 | 规则 |
|---|---|
| 创建群 | 创建者自动成为群主，并加入群成员 |
| 邀请成员 | 仅群主可操作；目标必须是已注册用户；最多 500 人 |
| 重复邀请 | 已存在成员跳过，返回实际新增数量 |
| 踢人 | 仅群主可操作；不能踢群主；被踢后立即失权 |
| 主动退群 | 仅普通成员可操作；群主不能退群 |
| 改名 | 仅群主可操作；解散后不可改名 |
| 解散 | 仅群主可操作；保留群、成员关系和消息，状态改为只读 |
| 解散后访问 | 原成员可查看群信息、成员列表和历史消息；不可发送或管理 |
| 新成员历史 | 可查看全部历史，不做入群时间过滤 |
| 本地缓存 | 服务端失权不追回客户端已经缓存的内容 |

## 5. 数据模型

### 5.1 `groups`

```text
id          CHAR(16)    主键，服务端 crypto/rand 生成 8 字节 hex
name        VARCHAR(64) 群名称
owner_uid   VARCHAR(32) 群主 uid
status      TINYINT      0=active，1=dissolved
created_at  DATETIME(3)
updated_at  DATETIME(3)
dissolved_at DATETIME(3) NULL
INDEX idx_owner_uid(owner_uid)
```

### 5.2 `group_members`

```text
group_id   CHAR(16)
uid        VARCHAR(32)
joined_at  DATETIME(3)
PRIMARY KEY(group_id, uid)
INDEX idx_uid_group(uid, group_id)
```

- 只保存当前成员关系。
- 解散时不删除成员行，原成员凭成员关系继续拥有只读权限。
- 踢人、退群时删除对应成员行。
- 不使用物理外键，引用完整性由业务层保证。

### 5.3 `messages`

不新增群消息表，不新增 `group_id` 字段。现有 `conv_id` 是不透明会话键：

- 单聊：`p:{uidA}:{uidB}`；
- 群聊：`g:{groupID}`。

`(conv_id, seq)` 与 `(conv_id, msg_id)` 两个唯一索引、发号器、SYNC 和客户端水位逻辑全部复用。

## 6. 群消息协议

### 6.1 发送

- 群聊 `Envelope.To` 直接填会话键 `g:{groupID}`。
- 单聊继续填对方 uid，由 logic 推导 `p:` 会话键。
- gateway 仍强制改写 `Envelope.From` 为连接身份。
- logic 在查重前校验：群存在、发送者是当前成员、群状态为 active。
- 落库成功后查询当前成员 uid 列表，逐个查路由并定向发布。
- 成员列表包含发送者，因此发送者的其他设备也会收到扇出副本；发送设备按 seq 去重。

### 6.2 同步

- `SyncRequest.conv_id` 为 `g:{groupID}`。
- logic 只校验当前成员关系；群解散后原成员仍可 SYNC。
- 退群或被踢后 SYNC 返回 `PermissionDenied`。
- 返回的群消息 `Envelope.To` 为 `g:{groupID}`，单聊保持返回对方 uid。

### 6.3 推送

```text
logic 落库
  → 查询 group_members
  → 对每个 uid route.Lookup
  → 对每个 (uid, gateway) PUBLISH push:{gateway}
  → gateway hub.deliver(uid, envelope)
  → 本机该 uid 的所有设备
```

- 离线成员不发布，消息已落库，后续 SYNC 补齐。
- 路由或发布失败只降级实时推送，不失败发送。
- 不重试推送。
- `SendMessageResponse.delivered` 对群聊表示“至少一个成员的定向发布成功”，仅作提示。
- 允许踢人/退群/解散与在途发送、SYNC、推送并发：管理操作提交后，新到达的请求立即失权；已经通过成员校验但尚未落库、尚未完成读取或尚未写入 socket 的在途请求可以正常完成。M4 不把权限校验与消息读写放入同一事务串行化。

## 7. 群管理 API

群管理走 logic 的 HTTP 服务，使用 `Authorization: Bearer <access_token>`。消息仍走 WS/gRPC。HTTP 请求体上限 64KB，响应为 JSON。

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/groups` | 创建群 |
| GET | `/groups` | 列出我加入的群，含已解散群，按创建时间倒序 |
| GET | `/groups/{id}` | 查看群信息 |
| GET | `/groups/{id}/members` | 查看成员 uid 列表，按 uid 升序 |
| PATCH | `/groups/{id}` | 群主改名 |
| POST | `/groups/{id}/members` | 群主批量邀请 |
| DELETE | `/groups/{id}/members/{uid}` | 群主踢人 |
| POST | `/groups/{id}/leave` | 普通成员退群 |
| POST | `/groups/{id}/disband` | 群主解散 |

### 7.1 请求/响应

- 创建：`{"name":"项目群","members":["bob","carol"]}`；创建者自动加入，重复 uid 去重。
- 改名：`{"name":"新群名"}`。
- 邀请：`{"uids":["dave","erin"]}`；响应包含 `added`。
- 其他操作无请求体。
- 群信息响应：`id`、`name`、`owner_uid`、`status`、`created_at`、`updated_at`、`dissolved_at`。

### 7.2 校验与错误

- 群名称为 1~64 个 Unicode 字符。
- 创建/邀请时所有目标用户必须存在；任一不存在则整批失败，不产生部分写入。
- 邀请后成员数超过 500 返回 `group_full`。
- 已解散群的所有管理操作返回 `group_dissolved`。
- 群主踢自己、群主退群返回 `owner_cannot_leave`。
- 非成员访问群信息、成员列表、历史返回 `not_found`，避免泄露群是否存在。
- 非群主执行管理操作返回 `not_group_owner`。
- 错误响应统一为 `{"error":"<code>"}`。

## 8. 代码边界

- `internal/store/groups.go`：群表读写、事务、行锁、权限与人数上限的最终校验。
- `internal/group/service.go`：群 ID 生成、输入校验、业务操作、logic 需要的成员访问接口。
- `internal/group/http.go`：Bearer token 校验、HTTP 路由、请求解析、领域错误到 HTTP 状态的映射。
- `internal/logic/service.go`：识别 `g:` 会话，发送/SYNC 权限校验，群成员扇出。
- `cmd/logic/main.go`：组装 group service，并把群 HTTP 路由挂到现有 HTTP 服务。
- `cmd/imcli/main.go`：新增 `-group` 参数；群聊目标为 `g:{id}`，其他缓存与重连逻辑不变。
- `scripts/schema.sql`：追加两张群表。
- `scripts/smoke3.sh`：群聊端到端验收。

## 9. 验收标准

- 单测覆盖群创建、权限、人数上限、解散只读、退群/踢人失权、重复邀请、批量失败原子性。
- logic 单测覆盖群发送、群 SYNC、非成员拒绝、解散后发送拒绝、解散后读取允许、按群成员扇出、推送失败不影响落库。
- MySQL 集成测试覆盖行锁下并发邀请不超过 500、事务回滚。
- 双 gateway smoke 覆盖跨实例群投递、多端同步、新成员看历史、踢人/退群后失权、解散只读、消息恰好落库一次、水位与 DB 对齐。
- 全量 `go build ./...`、`go vet ./...`、`CGO_ENABLED=1 go test -race -count=2 ./...` 通过。
- 不创建 git commit，除非用户明确要求。
