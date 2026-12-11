# M4 群聊实现计划

> **面向 AI 代理的工作者：** 必需子技能：使用 subagent-driven-development（推荐）或 executing-plans 逐任务实现此计划。步骤使用复选框（`- [ ]`）语法来跟踪进度。

**目标：** 在现有消息内核上增加 ≤500 人小群聊：单群主管理、全量历史可见、解散只读、退群/踢人失权，并复用 messages 表与定向路由推送。

**架构：** 新增 `groups` / `group_members` 两张表；群消息使用 `conv_id = g:{groupID}`，继续走“查重→领号→落库→推送”。群管理走 logic HTTP + Bearer JWT；群消息仍走 WS/gRPC。logic 按当前群成员查 Redis 路由并定向 Pub/Sub，gateway 本机 hub 多端扇出。

**技术栈：** Go 1.26.4、sqlx、MySQL 8、Redis 7、gorilla/websocket、gRPC/protobuf、stdlib net/http。

**规格：** `docs/superpowers/specs/2026-11-24-m4-group-chat-design.md`；项目总规格 `docs/SPEC.md`。

## 全局约束

- 群规模上限 500 人，含群主。
- 单群主模型；多管理员、权限转移不在本期。
- 新成员可看全部历史；不做入群时间过滤。
- 退群/被踢后新请求立即失去服务端读、写、推送权限；本地旧缓存不追回。
- 解散后只读：原成员可看历史，不能发送，所有管理操作冻结。
- 管理操作提交后，新到达的发送/SYNC 请求失权；已经在途的请求可完成。
- 群消息与单聊共用 `messages` 表；不新增群消息表，不新增 `group_id` 字段。
- 不引入按群 Redis 频道；客户端不直连 Redis。
- imcli 保持简单验证客户端；不做有限缓存、向后历史分页、定时清理。
- 集成测试每测试独占资源，清理覆盖所有触碰的表/键；禁 TRUNCATE/FlushDB。
- 验证前 `docker compose ps` 确认 MySQL/Redis healthy；smoke 前检查端口空闲。
- Windows 下 `-race` 需要 mingw gcc 与 `CGO_ENABLED=1`。
- 不创建 git commit，除非用户明确要求；本计划所有任务以验证结束，不包含 commit 步骤。

## 审查重点（Review Focus）

1. 非成员、被踢者、退群者读取群信息/成员/历史：必须拒绝，且不泄露群是否存在；对应任务 3、4 的 `TestGroupGetNonMemberHidden`、`TestSyncGroupNonMemberDenied`。
2. 解散后发送或管理：必须拒绝；解散后原成员读取历史：必须允许；对应任务 2、3、4 的解散测试。
3. 并发邀请导致超过 500 人：事务行锁必须保证最终人数不超过上限；对应任务 2 `TestConcurrentInviteRespectsCap`。
4. 批量创建/邀请包含不存在用户：整批失败，不产生部分群或部分成员；对应任务 1、2 的原子性测试。
5. 群成员离线或推送失败：消息仍恰好落库一次，在线成员可收，离线成员后续 SYNC 可补；对应任务 4、6。
6. 群主踢自己或主动退群：必须拒绝；普通成员不能执行群主管理操作；对应任务 2、3。

## 文件结构

| 文件 | 职责 |
|---|---|
| `scripts/schema.sql` | 追加 groups/group_members 表结构 |
| `internal/store/groups.go` | 群与成员关系的持久化、事务、行锁、权限最终校验 |
| `internal/store/groups_test.go` | MySQL 集成测试，验证原子性、并发上限、权限边界 |
| `internal/group/service.go` | 群 ID 生成、名称校验、logic 需要的发送/读取/成员访问 |
| `internal/group/http.go` | Bearer 认证、群管理 HTTP 路由、错误码映射 |
| `internal/group/service_test.go` / `http_test.go` | 群业务与 HTTP 单元测试 |
| `internal/logic/service.go` | 识别 `g:` 会话，群发送/SYNC 权限与成员扇出 |
| `internal/logic/service_test.go` | fake groupAccess 下的群消息可靠性与权限测试 |
| `cmd/logic/main.go` | 装配 group service、logic gRPC、auth/group HTTP |
| `cmd/imcli/main.go` | `-group` 会话目标，复用现有连接/缓存/SYNC |
| `scripts/smoke3.sh` | 双 gateway 群聊端到端验收 |
| `docs/SPEC.md` | 同步群聊规格与 M4 子项状态 |

---

### 任务 1：群表结构与存储层读模型/创建

**文件：**
- 修改：`scripts/schema.sql`（追加两张表）
- 创建：`internal/store/groups.go`
- 测试：`internal/store/groups_test.go`

- [ ] **步骤 1：追加 schema**

在 `scripts/schema.sql` 追加：

```sql
CREATE TABLE IF NOT EXISTS groups (
  id           CHAR(16)    NOT NULL PRIMARY KEY,
  name         VARCHAR(64) NOT NULL,
  owner_uid    VARCHAR(32) NOT NULL,
  status       TINYINT     NOT NULL DEFAULT 0,
  created_at   DATETIME(3) NOT NULL,
  updated_at   DATETIME(3) NOT NULL,
  dissolved_at DATETIME(3) NULL,
  KEY idx_owner_uid (owner_uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS group_members (
  group_id  CHAR(16)    NOT NULL,
  uid       VARCHAR(32) NOT NULL,
  joined_at DATETIME(3) NOT NULL,
  PRIMARY KEY (group_id, uid),
  KEY idx_uid_group (uid, group_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

对已有开发库执行：`docker exec -i im-mysql mysql -uroot -pimdev123 im < scripts/schema.sql`。

- [ ] **步骤 2：编写失败的存储层测试**

创建 `internal/store/groups_test.go`。测试助手要求：
- 读取 `IM_TEST_MYSQL_DSN`，未设置则 skip；
- 每个测试创建独占用户，用户名前缀 `gt_<TestName>_`；
- 每个测试生成 16 位 hex groupID，并在 `t.Cleanup` 中按该 groupID 删除 `group_members`、`groups`、`messages WHERE conv_id='g:'+id`，同时删除本测试创建的用户；
- 禁止 TRUNCATE。

先写这些测试：
- `TestCreateGroupAndGet`：创建 owner=alice、members=[bob, carol]，断言 owner 自动成为成员，`GetGroup` 返回 name/owner/status=active。
- `TestCreateGroupDeduplicatesAndRemovesOwner`：members 含重复 uid 和 owner，断言成员列表无重复且 owner 只出现一次。
- `TestCreateGroupUnknownUserAtomic`：members 含不存在用户，断言返回 `ErrUserNotFound`，且 groups/group_members 无残留。
- `TestListGroupsByMember`：用户只看到自己加入的群，按 created_at 倒序。
- `TestListGroupMembersSorted`：成员 uid 升序。
- `TestIsGroupMember`：成员 true，非成员 false。
- `TestCreateGroupCap500`：owner + 500 个初始成员拒绝；owner + 499 个初始成员成功。

- [ ] **步骤 3：运行测试验证失败**

运行：

```bash
IM_TEST_MYSQL_DSN='root:imdev123@tcp(127.0.0.1:3306)/im?parseTime=true' go test ./internal/store/ -run 'TestCreateGroup|TestListGroups|TestListGroupMembers|TestIsGroupMember' -count=1
```

预期：FAIL，缺少 `Group` 类型或群存储方法。

- [ ] **步骤 4：实现最小存储层**

在 `internal/store/groups.go` 定义：

```go
type Group struct {
    ID          string     `db:"id"`
    Name        string     `db:"name"`
    OwnerUID    string     `db:"owner_uid"`
    Status      int8       `db:"status"`
    CreatedAt   time.Time  `db:"created_at"`
    UpdatedAt   time.Time  `db:"updated_at"`
    DissolvedAt *time.Time `db:"dissolved_at"`
}

const (
    GroupActive    int8 = 0
    GroupDissolved int8 = 1
)

var (
    ErrGroupNotFound    = errors.New("group not found")
    ErrNotGroupOwner    = errors.New("not group owner")
    ErrGroupDissolved   = errors.New("group dissolved")
    ErrNotGroupMember   = errors.New("not group member")
    ErrOwnerCannotLeave = errors.New("owner cannot leave")
    ErrGroupFull        = errors.New("group full")
    ErrUserNotFound     = errors.New("user not found")
)
```

实现签名：

```go
func (s *Store) CreateGroup(ctx context.Context, id, name, ownerUID string, memberUIDs []string) error
func (s *Store) GetGroup(ctx context.Context, id string) (*Group, error)
func (s *Store) ListGroupsByMember(ctx context.Context, uid string) ([]Group, error)
func (s *Store) ListGroupMembers(ctx context.Context, groupID string) ([]string, error)
func (s *Store) IsGroupMember(ctx context.Context, groupID, uid string) (bool, error)
```

行为钉死：
- `CreateGroup` 在一个事务内完成：去重成员、移除 owner、校验所有用户存在、校验总人数 ≤500、插入 groups、插入 owner 与成员。
- 任一用户不存在返回 `ErrUserNotFound`，事务回滚。
- `GetGroup` 未找到返回 `(nil, nil)`。
- `ListGroupsByMember` 通过 `group_members` join `groups`，按 `created_at DESC`。
- `ListGroupMembers` 按 `uid ASC`。

- [ ] **步骤 5：运行测试验证通过**

运行同步骤 3，预期 PASS；再跑 `-count=2` 验证清理无残留。

---

### 任务 2：群管理事务与权限边界

**文件：**
- 修改：`internal/store/groups.go`
- 测试：`internal/store/groups_test.go`

- [ ] **步骤 1：编写失败的管理事务测试**

新增测试：
- `TestRenameGroupOwnerOnlyAndActive`：非 owner 返回 `ErrNotGroupOwner`；owner 改名成功。
- `TestAddGroupMembersDedupAndAddedCount`：重复邀请已存在成员跳过，返回实际新增数。
- `TestAddGroupMembersUnknownUserAtomic`：批量中含不存在用户，返回 `ErrUserNotFound`，成员数不变。
- `TestAddGroupMembersCap500`：当前 499 人时新增 1 人成功；再新增返回 `ErrGroupFull`。
- `TestConcurrentInviteRespectsCap`：创建 owner + 498 个成员，两个 goroutine 并发各邀请 1 个不同用户，最终恰好一个成功，成员数 500。
- `TestRemoveGroupMemberOwnerOnly`：非 owner 拒绝；owner 不能踢自己；踢普通成员成功。
- `TestLeaveGroupOwnerCannot`：普通成员退群成功；owner 返回 `ErrOwnerCannotLeave`。
- `TestDisbandGroupKeepsMembersAndBlocksMutations`：解散后 status=dissolved、dissolved_at 非空；成员行保留；rename/invite/kick/leave/disband 均返回 `ErrGroupDissolved`；`IsGroupMember` 仍 true。

- [ ] **步骤 2：运行测试验证失败**

运行：

```bash
IM_TEST_MYSQL_DSN='root:imdev123@tcp(127.0.0.1:3306)/im?parseTime=true' go test ./internal/store/ -run 'TestRenameGroup|TestAddGroupMembers|TestConcurrentInvite|TestRemoveGroupMember|TestLeaveGroup|TestDisbandGroup' -count=1
```

预期：FAIL，缺少管理方法。

- [ ] **步骤 3：实现事务化群管理方法**

新增签名：

```go
func (s *Store) RenameGroup(ctx context.Context, groupID, ownerUID, name string) error
func (s *Store) AddGroupMembers(ctx context.Context, groupID, ownerUID string, uids []string) (int, error)
func (s *Store) RemoveGroupMember(ctx context.Context, groupID, ownerUID, targetUID string) error
func (s *Store) LeaveGroup(ctx context.Context, groupID, uid string) error
func (s *Store) DisbandGroup(ctx context.Context, groupID, ownerUID string) error
```

所有变更方法必须：
1. `BeginTxx` 开事务；
2. `SELECT ... FROM groups WHERE id=? FOR UPDATE` 锁群行；
3. 群不存在返回 `ErrGroupNotFound`；
4. status=dissolved 返回 `ErrGroupDissolved`；
5. 管理操作校验 owner；
6. 在事务内完成人数、成员存在性、用户存在性校验；
7. 成功提交，失败回滚。

`AddGroupMembers` 使用行锁串行化并发邀请；新增后总数 >500 返回 `ErrGroupFull`。`RemoveGroupMember` 禁止 targetUID==ownerUID。`LeaveGroup` 禁止 uid==ownerUID。`DisbandGroup` 只更新 groups，不删除 group_members/messages。

- [ ] **步骤 4：运行测试验证通过**

运行同步骤 2，预期 PASS；再跑 `-count=2`。

---

### 任务 3：群业务服务与 HTTP API

**文件：**
- 创建：`internal/group/service.go`
- 创建：`internal/group/http.go`
- 测试：`internal/group/service_test.go`
- 测试：`internal/group/http_test.go`

- [ ] **步骤 1：编写失败的 service 测试**

使用内存 fake store，覆盖：
- `TestCreateGenerates16HexIDAndValidatesName`：ID 长度 16；空名/超过 64 个 Unicode 字符拒绝。
- `TestGroupGetNonMemberHidden`：非成员调用 Get/Members 返回 `ErrGroupNotFound`。
- `TestAuthorizeSend`：非成员 `ErrNotGroupMember`；解散群 `ErrGroupDissolved`；active 成员通过。
- `TestCanReadDissolvedMember`：解散后原成员 true；退群/被踢后 false。
- `TestMemberUIDs`：返回当前成员列表。

- [ ] **步骤 2：运行 service 测试验证失败**

运行：`go test ./internal/group/ -run 'TestCreate|TestGroupGet|TestAuthorizeSend|TestCanRead|TestMemberUIDs' -count=1`

预期：FAIL，缺少 `group.Service`。

- [ ] **步骤 3：实现 group.Service**

定义窄接口 `groupStore`，方法集合与任务 1/2 的 Store 方法一致。实现：

```go
type Service struct { store groupStore }
func NewService(st groupStore) *Service

func (s *Service) Create(ctx context.Context, ownerUID, name string, members []string) (*store.Group, error)
func (s *Service) List(ctx context.Context, uid string) ([]store.Group, error)
func (s *Service) Get(ctx context.Context, groupID, uid string) (*store.Group, error)
func (s *Service) Members(ctx context.Context, groupID, uid string) ([]string, error)
func (s *Service) Rename(ctx context.Context, groupID, ownerUID, name string) error
func (s *Service) Invite(ctx context.Context, groupID, ownerUID string, uids []string) (int, error)
func (s *Service) Kick(ctx context.Context, groupID, ownerUID, targetUID string) error
func (s *Service) Leave(ctx context.Context, groupID, uid string) error
func (s *Service) Disband(ctx context.Context, groupID, ownerUID string) error
func (s *Service) AuthorizeSend(ctx context.Context, groupID, uid string) error
func (s *Service) CanRead(ctx context.Context, groupID, uid string) (bool, error)
func (s *Service) MemberUIDs(ctx context.Context, groupID string) ([]string, error)
```

行为钉死：
- Create 使用 `crypto/rand` 生成 8 字节并 hex 编码；名称 trim 后按 `utf8.RuneCountInString` 校验 1~64。
- Get/Members 先查成员关系；非成员统一返回 `ErrGroupNotFound`。
- AuthorizeSend 顺序：群存在 → active → 当前成员。
- CanRead 只查当前成员关系，解散不阻断。

- [ ] **步骤 4：运行 service 测试验证通过**

运行同步骤 2，预期 PASS。

- [ ] **步骤 5：编写失败的 HTTP 测试**

使用 `httptest`，Bearer token 由 `auth.IssueAccessToken` 生成。覆盖：
- `TestHTTPUnauthorized`：无/错 token 返回 401。
- `TestHTTPCreateGroup`：201，响应含 id/name/owner_uid/status。
- `TestHTTPInviteAddedCount`：200，响应含 added。
- `TestHTTPForbiddenForNonOwner`：普通成员改名/邀请/踢人/解散返回 403。
- `TestHTTPOwnerCannotLeave`：403。
- `TestHTTPDissolvedManagementConflict`：解散后管理操作 409。
- `TestHTTPNonMemberGetNotFound`：404。
- `TestHTTPKickAndLeave`：成功 204；被踢/退群后 Get 404。

- [ ] **步骤 6：运行 HTTP 测试验证失败**

运行：`go test ./internal/group/ -run TestHTTP -count=1`

预期：FAIL，缺少 HTTP handlers。

- [ ] **步骤 7：实现 HTTP handlers**

实现：

```go
type Handlers struct { svc *Service; secret []byte }
func NewHandlers(svc *Service, secret []byte) *Handlers
func (h *Handlers) Routes() *http.ServeMux
```

路由：

```text
POST   /groups
GET    /groups
GET    /groups/{id}
PATCH  /groups/{id}
GET    /groups/{id}/members
POST   /groups/{id}/members
DELETE /groups/{id}/members/{uid}
POST   /groups/{id}/leave
POST   /groups/{id}/disband
```

行为钉死：
- `Authorization: Bearer <token>`，调用 `auth.ParseAccessToken` 取 uid；失败 401。
- 请求体 `http.MaxBytesReader` 64KB。
- 创建请求 `{"name":...,"members":[...]}`；邀请请求 `{"uids":[...]}`；改名请求 `{"name":...}`。
- 错误映射：invalid body/name→400；ErrGroupNotFound/ErrUserNotFound/ErrNotGroupMember→404；ErrNotGroupOwner/ErrOwnerCannotLeave→403；ErrGroupDissolved/ErrGroupFull→409；其他→500。
- 错误响应 `{"error":"<code>"}`。

- [ ] **步骤 8：运行 HTTP 测试验证通过**

运行同步骤 6，预期 PASS；再跑 `go test ./internal/group/ -count=2`。

---

### 任务 4：logic 群消息发送/SYNC/扇出与进程装配

**文件：**
- 修改：`internal/logic/service.go:39-49`、`:60-145`、`:166-213`、`:216-218`
- 修改：`internal/logic/service_test.go`
- 修改：`cmd/logic/main.go:51-67`
- 测试：`internal/logic/service_test.go`

- [ ] **步骤 1：编写失败的 logic 群聊测试**

新增 fake `groupAccess`，支持群状态、成员列表和错误注入。新增测试：
- `TestSendGroupMessagePersistsOnceAndFansOutMembers`：alice/bob/carol 群，alice 发送；messages 恰好一条 `g:<id>`；对每个在线成员及其 gateway 定向发布；发送者也在扇出列表。
- `TestSendGroupNonMemberDenied`：非成员发送返回 PermissionDenied，不领号不落库。
- `TestSendGroupDissolvedDenied`：解散群发送返回 FailedPrecondition，不领号不落库。
- `TestSendGroupPushFailureStillPersists`：Publish 失败，消息仍落库，响应 seq 正常。
- `TestSyncGroupMemberReadsHistory`：新成员 since=0 可拉到全部历史。
- `TestSyncGroupNonMemberDenied`：非成员/被踢/退群返回 PermissionDenied。
- `TestSyncGroupDissolvedMemberAllowed`：解散后原成员可 SYNC。
- `TestGroupEnvelopeToIsConvID`：群发送与 SYNC 返回的 `Envelope.To == g:<id>`。
- 更新既有单聊测试以适配新 `NewService` 签名，单聊行为不得变化。

- [ ] **步骤 2：运行测试验证失败**

运行：`go test ./internal/logic/ -run 'TestSendGroup|TestSyncGroup|TestGroupEnvelope' -count=1`

预期：FAIL，logic 尚未识别群会话。

- [ ] **步骤 3：实现 logic 群聊分支**

新增接口：

```go
type groupAccess interface {
    AuthorizeSend(ctx context.Context, groupID, uid string) error
    CanRead(ctx context.Context, groupID, uid string) (bool, error)
    MemberUIDs(ctx context.Context, groupID string) ([]string, error)
}
```

修改：

```go
func NewService(st messageStore, alloc seqAllocator, routes routeLookup, pub publisher, groups groupAccess) *Service
func Register(srv *grpc.Server, st messageStore, alloc seqAllocator, routes routeLookup, pub publisher, groups groupAccess)
```

行为钉死：
- `Envelope.To` 以 `g:` 开头时视为群会话，`conv_id = env.To`；否则走原单聊推导。
- 群发送在查重前调用 `AuthorizeSend`；错误映射：ErrGroupNotFound→NotFound，ErrNotGroupMember→PermissionDenied，ErrGroupDissolved→FailedPrecondition。
- 落库成功后调用 `MemberUIDs` 并执行群扇出；成员查询失败只降级推送，不失败发送。
- 新增 `fanoutMembers(ctx context.Context, env *imv1.Envelope, uids []string) bool`：逐 uid 查路由并定向发布，任一发布成功则 delivered=true。
- 单聊 `fanout` 保持原语义。
- `Sync` 对 `g:` 会话调用 `CanRead`；false 返回 PermissionDenied；群消息响应 `To=req.ConvId`。

- [ ] **步骤 4：装配 logic 进程**

修改 `cmd/logic/main.go`：
- 创建 `groupSvc := group.NewService(st)`；
- `logic.Register(grpcSrv, st, alloc, routes, pub, groupSvc)`；
- 创建 `group.NewHandlers(groupSvc, []byte(cfg.JWTSecret)).Routes()`；
- 用根 `http.ServeMux` 挂载：`/` 到 auth mux，`/groups` 与 `/groups/` 到 group mux；不要 StripPrefix。

- [ ] **步骤 5：运行测试与构建验证**

运行：

```bash
go test ./internal/logic/ -count=2
go build ./...
go vet ./...
```

预期：logic 测试 PASS，构建/vet 无错误。

---

### 任务 5：imcli 支持群会话目标

**文件：**
- 修改：`cmd/imcli/main.go:34-103`、`:153-159`
- 测试：`cmd/imcli/main_test.go`

- [ ] **步骤 1：编写失败的客户端目标测试**

创建 `cmd/imcli/main_test.go`：
- `TestTargetConversationSingle`：user=alice、peer=bob、group=""，返回 conv=`p:alice:bob`，to=`bob`。
- `TestTargetConversationGroup`：group=`abc123`，返回 conv=`g:abc123`，to=`g:abc123`。
- `TestTargetConversationRejectsBoth`：peer 与 group 同时设置返回错误。

- [ ] **步骤 2：运行测试验证失败**

运行：`go test ./cmd/imcli/ -run TestTargetConversation -count=1`

预期：FAIL，缺少目标推导函数。

- [ ] **步骤 3：实现 -group 参数**

新增 flag：

```go
group := flag.String("group", "", "group id for group chat; mutually exclusive with -peer")
```

实现：

```go
func targetConversation(user, peer, group string) (convID, to string, err error)
```

行为钉死：
- group 非空：convID=`g:`+group，to=convID；
- peer 非空：沿用排序单聊 convID，to=peer；
- 两者都空或都非空：返回错误；
- 单聊分支必须复用现有 `conversationID(user, peer)`，不要删除或改名该函数，避免破坏既有缓存测试；
- main 中用该函数替换原 `conversationID` 调用，Envelope.To 使用 to，缓存仍使用 convID。

不新增群管理命令；群管理由 HTTP API/curl 验证。

- [ ] **步骤 4：运行测试验证通过**

运行：

```bash
go test ./cmd/imcli/ -count=2
go build ./...
```

预期：PASS。

---

### 任务 6：双 gateway 群聊端到端验收脚本

**文件：**
- 创建：`scripts/smoke3.sh`

- [ ] **步骤 1：编写 smoke3 脚本**

脚本必须覆盖：
1. `docker compose up -d`；检查 8081/8083/9002/8082 端口空闲。
2. 启动 logic、gw-1、gw-2；注册 alice/bob/carol/dave。
3. 通过 `/login` 获取 access token；alice 创建群，初始成员 bob/carol；解析 groupID。
4. 启动长连接设备：bob1@gw-1、bob2@gw-2、carol1@gw-2、alice1@gw-1，均使用 `-group <id>` 和独立 `-dir`。
5. 标记 G1：alice 发送；断言 bob1/bob2/carol1 收到，DB 恰好 1 条。
6. 邀请 dave；启动 dave1 客户端；断言 dave 通过 SYNC 看到 G1。标记 G2：dave 发送；断言其他在线成员收到。
7. 踢 bob；标记 G3：alice 发送；断言 bob1/bob2 不收 G3；短 bob 客户端重连 SYNC 失败。
8. carol 退群；标记 G4：alice 发送；断言 carol1 不收 G4；短 carol 客户端 SYNC 失败。
9. 解散群；标记 G5：alice 发送失败且不入库；改名/邀请/踢人/退群/再次解散均 409。
10. 解散后短 dave 客户端仍可 SYNC 历史；断言看到 G4，看不到 G5。
11. 终态：G1~G4 各恰好落库 1 次，G5 为 0；groups.status=1；bob/carol 成员行不存在，alice/dave 存在；alice1/dave1 缓存水位等于 DB 最大 seq。
12. 缓存路径使用真实布局：`$CACHE/<device>/<uid>/g_<groupID>.json`。
13. cleanup 杀掉所有子进程；失败时输出相关日志。

- [ ] **步骤 2：构建二进制并运行 smoke3**

运行：

```bash
go build -o bin/logic.exe ./cmd/logic
go build -o bin/gateway.exe ./cmd/gateway
go build -o bin/imcli.exe ./cmd/imcli
bash scripts/smoke3.sh
```

预期：`SMOKE3 PASS`，并输出群聊跨实例投递、历史可见、失权、解散只读与水位对齐结果。

- [ ] **步骤 3：重复运行验证无假阳性**

再次运行 `bash scripts/smoke3.sh`，预期仍 PASS；检查端口无残留进程。

---

### 任务 7：规格同步与全量回归

**文件：**
- 修改：`docs/SPEC.md`
- 修改：`docs/PITFALLS.md`（仅当本轮真实踩坑时追加）

- [ ] **步骤 1：更新 SPEC**

更新内容：
- §4/§7 增加群表与 `g:{groupID}` 会话键；
- §5/§6 增加群发送/SYNC 权限与群扇出；
- §8 或新增小节说明群管理 HTTP API、单群主、解散只读、弱一致在途边界；
- §10 将 M4 拆分为“群聊已完成”和“presence/准入限流/压测待做”，不要把整个 M4 标完成；
- §11 增加 smoke3 验收标准。

- [ ] **步骤 2：全量验证**

运行：

```bash
docker compose ps
go build ./...
go vet ./...
export PATH="$PATH:/c/Users/81487/scoop/apps/mingw/current/bin"
CGO_ENABLED=1 IM_TEST_MYSQL_DSN='root:imdev123@tcp(127.0.0.1:3306)/im?parseTime=true' IM_TEST_REDIS_ADDR=127.0.0.1:6379 go test -race -count=2 ./...
bash scripts/smoke.sh
bash scripts/smoke2.sh
bash scripts/fault.sh
bash scripts/smoke3.sh
```

预期：build/vet 无错误；全量 race 测试 PASS；四个 smoke/fault 脚本 PASS。

- [ ] **步骤 3：向用户提交验证证据**

汇报：测试命令与结果、smoke3 关键断言、群聊权限边界、未做的 M4 子项。等待用户 code review；不主动进入 presence/限流/压测。
