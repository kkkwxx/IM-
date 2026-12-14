# IM 消息内核 · 项目规格（Spec）

> 本文档是项目的唯一权威规格：定位、范围、架构、协议、可靠性模型、路线图。
> 后续开发以本文档为准；偏离本文档的设计变更须先更新本文档。
> M4.4 补充用户资料、找人和基础通讯录。消息可靠性、跨实例投递和容量验证仍是后端主线。

## 1. 定位

企业协作平台（飞书类）的**消息内核子系统**，不是完整飞书。Go 后端求职简历项目，
要求每个设计决策能回答：为什么是这个方案、数字怎么算、挂了怎么办、比简单方案好在哪。

形态：分布式精简版——`gateway`（接入层）+ `logic`（业务层）两个服务，M3 起 gateway 多实例。

## 2. 范围

**做**：单聊、小群群聊（≤500 人）、在线状态/typing、多端同步、基础通讯录（M4.4）、人机混合群聊（M5）。

**不做**（非目标）：已读回执、撤回、富媒体、音视频、组织架构、消息搜索、Kafka、
万人群、好友备注与分组、联系人推荐。使用账号 UID 即可直接发起私聊。

## 3. 量化目标（简历可写、验收可测）

| 指标 | 目标 | 验证方式 |
|---|---|---|
| 单机长连接 | ≥ 2 万 | 待验证。本轮热点群使用双 Gateway 各 250 个连接。 |
| 在线推送延迟 | P99 < 100 ms | [imload 端到端直方图](../../README.md#最终版容量验收)。同机 500 人在线群、8 人轮发，120 和 150 条/s 的 30 分钟整轮 P99 分别为 59.5 和 88.5 ms。180 条/s 在 5 分钟测试中超标。 |
| 可靠性 | 已提交消息可由有权设备补齐 | [强杀进程、缺号及重连实验](../阶段报告/dual-gateway-recovery.md)。按消息 ID 和序号核对 MySQL 与设备 SYNC。 |
| 分布式正确性 | 双 Gateway 跨实例投递正确 | M3 双实例 smoke、[跨网关设备对账](../阶段报告/dual-gateway-baseline.md) |

## 4. 架构

```
客户端(imcli/agent) ──WS(protobuf Frame)──> gateway 集群 ──gRPC──> logic ──> MySQL(消息真相)
     ^                                     |  ↑                    └──> Redis(seq 发号/路由表)
     └── 推送：logic 查路由表 → Redis Pub/Sub 定向频道 push:{gwAddr} → gateway 订阅扇出 ──┘
```

- **gateway**：持有连接，只做接入/心跳/背压/帧分发/身份强制/路由登记续期，不碰 DB。
  有状态（长连接不可序列化/迁移），多实例水平扩展；客户端经四层 LB 落到任一实例。
- **logic**：校验、幂等、发号、落库、查路由、定向发布、同步查询。无状态，可任意扩缩。
  同一进程还挂 auth 与群管理 HTTP（stdlib net/http，M4 起 `/groups` 路由）。
- **单一契约**：`api/proto/im/v1/im.proto` 同时定义 WS 帧与 gRPC 服务，生成代码不手改。
- 拆分动机：DB IO（毫秒级）与连接收发（微秒级）混部会耗尽线程池雪崩。

### 4.1 分布式路由与推送（M3 已实现）

- 方案权衡：A 纯路由+反向 gRPC（gateway 要监听 gRPC、logic 维护连接池）；
  B 纯 Pub/Sub 全局广播（N 实例 N 倍浪费）；**C 路由表+定向 Pub/Sub（选定）**——
  路由表回答"在哪"，Pub/Sub 回答"怎么送"，gateway 不再监听 gRPC（反向 Push 服务退役）。
- Pub/Sub 允许丢（不存离线消息）——恰好匹配可靠性模型：推送只是通知，真相在库，SYNC 兜底。
- **扇出双方**：logic 查接收方 + 发送方路由，每 uid 每 gw 发一份 `PushRequest{user_id, envelope}`。
  发送方其他设备据此多端同步；发送设备收到本地回执 + 扇出副本，客户端按 (conv_id, seq) 去重。
- 路由/发布失败只降级推送（delivered=false），绝不失败发送。
- 崩溃自愈（crash-only）：gateway 崩溃 → 心跳停 → 路由条目最迟 TTL 过期 + 读时过滤双保险；
  客户端退避重连到任一存活实例，重新登记 + 先 SYNC 补齐。恢复路径 = 正常启动路径。

### 4.2 群聊扩展（M4 已实现）

- 会话键是不透明字符串：单聊 `p:{uidA}:{uidB}`（uid 排序拼接），群聊 `g:{groupID}`。
  群消息与单聊共用 `messages` 表、发号器、SYNC 与客户端水位逻辑，零新协议。
- 群扇出复用 M3 路由表和定向 Pub/Sub。每个 Logic 限制 24 个并发群发送，名额从鉴权前持有到发布结束。
  满额时在分配序号前返回 Unavailable，客户端退避后用原消息 ID 重试。单聊和 SYNC 不占用群名额。
- Logic 提交后查询当前群成员。单实例 Redis 中每个脚本最多查 128 个 UID，一次 Pipeline 最多 4 个脚本。
  对各 Gateway 的 PUBLISH 合并为一次 Pipeline。每台网关只收到一份正文和本机目标列表，编码一次，共享给指定用户的设备队列。
- 群管理走 Logic HTTP（§9.1），消息仍走 WS/gRPC。Gateway 仅向列表中的用户逐设备入队。

## 5. 可靠性模型（核心设计）

**先落库拿 seq，推送只是通知；客户端凭 seq 水位增量同步兜底。**

- 推送通道**允许丢**：push 失败仅记录，`delivered=false` 不算发送失败。因此不需要 Kafka。
- 发送路径：`验证 → 推导 conv_id → 查重 → 领号 → 落库 → 推送 → 返回 seq`。
  - 查重在领号前：落库成功但响应丢失的重试 → 幂等返回原 seq，不领新号。
  - 落库失败的重试 → 领新号；旧号等后台结算明确作废后才可被同步跳过。
  - 落库失败**绝不推送**（否则推送与存储永久分歧）。
  - INSERT 撞 `uk_conv_msg` → 二次查询返回赢家 seq（并发重试收敛）。
- 幂等：客户端生成 `msg_id`（crypto/rand），DB `UNIQUE(conv_id, msg_id)` 最终防线。
- 防重号纵深：Redis INCR 原子发号；MySQL 的 `message_seq_slots` 主键 `(conv_id, seq)` 仲裁写入与作废。
  写入方在同一事务提交号位与消息，作废方提交废号记录后，迟到写入返回 `Aborted`。
  Gateway 在原 RPC 时间预算内用同一 `msg_id` 重试一次。

### 5.1 定序语义

- seq 是**会话内排序键**。同会话不同 seq 可并发提交，后台把**已结算水位**推进到每个号位都已提交或已作废的位置。
- Logic 空闲时每 250ms 扫描待结算会话，结算满一批时立即继续处理积压。
  遇到缺口时，较大号位写入不足 5 秒则等待，超过窗口才尝试写入废号。
  作废与消息写入争同一主键。后台批量更新会话水位，发送请求只写自己的号位和消息。
- 同一 TCP 连接内字节流有序，网络抖动只延迟不乱序；乱序发生在跨连接/多端/重试场景，可接受。
- 因果序（prev_msg_id 依赖链）不做，过度设计。
- 有序性作用域是会话，全局有序是过度约束且制造发号热点。

### 5.2 客户端水位同步

- 水位 = 客户端本地持久化的整数/会话："seq ≤ N 的消息我全有了"（连续前缀语义）。
- 上线/重连：`SYNC{conv_id, since=水位}` → `since < seq <= 已结算水位`，按 seq 升序分页，
  条数或帧大小触发截断时，服务端返回 `has_more=true`。客户端循环拉取到 `has_more=false`。**禁 OFFSET**。
- 水位推进规则：客户端收到同步页后直接将水位推到本批最大 seq；
  单条推送无覆盖证明 → `seq > 水位+1` 说明有洞，暂存并触发 SYNC 补齐，水位只推进连续前缀。
- 纪律：**先写本地缓存，再推水位**（崩溃时宁可重复不可丢；重复按 (conv_id, seq) 去重）。
- 空洞语义："连续覆盖"指存在的消息都收到，不存在的废号不需要等。
- limit 服务端钳制：0→默认 100，上限 200。外层 protobuf `Frame` 编码后最多 64 KiB，
  超限时只返回能装入帧的连续前缀，并用 `has_more=true` 提示客户端继续拉取。
- 已提交消息可以先实时推送。客户端遇到缺口时暂存推送；若 SYNC 暂时查不到可结算的记录，
  下一次定时补拉继续查。没有 `has_more` 表示当前已结算范围已取完。

### 5.3 客户端本地缓存（imcli，M2.5 已实现）

- 布局：`.imcli/<uid>/<conv_id>.json`（文件名冒号替换为下划线），内容 `{watermark, messages[]}`；
  `refresh_token` 单独文件，清缓存不清登录态。[PRODUCTION NOTE] 真实客户端用 SQLite，接口不变。
- 原子落盘：写 `.tmp` → `os.Rename` 覆盖；水位与消息同文件同次 rename，崩溃无撕裂态。
- 去重在写入时：`seq ≤ 水位` 或已在 pending → 丢弃，渲染层天然不重复。
- 账号级推送到达后，imcli 按单聊双方或群会话 ID 筛选当前会话，SYNC 响应也校验会话 ID。
- 洞缓冲：`seq > 水位+1` 的推送进 pending 并触发 SYNC；每条连接最多一个在途 SYNC；
  SYNC 响应整批 upsert → 水位推本批最大 → 排水 pending 连续前缀 → 有新增消息时落盘一次。
- 连接建立后立即 SYNC。第一次定时补拉额外等待 0～10 秒的随机延迟；之后按每轮同步的结果安排定时补拉。
  查到消息时将间隔恢复到 2 秒，整轮查不到消息时将间隔翻倍，最多等 10 秒。`has_more` 分页仍立即拉取。
  定时触发时已有同步在途则跳过本轮；同步连续 20 秒未完成时重连，再从本地水位发起 SYNC。
- 出站单写者：sendCh(256) + writePump，与服务端同款模式；正常退出先 flush 队列再关连接
  （否则 EOF 与最后一帧写入竞态会丢消息）。
- 启动顺序：加载缓存渲染历史 → refresh 续期/登录 → 连 WS → 入队初始 SYNC → 交互与分页补拉。
- 重连：1s 起 ×2 封顶 30s + 0~50% jitter；新连接从本地水位发起 SYNC，再接受用户发送；
  握手 401 自动续期一次；断线期间发送直接报错，不排队。
- imcli 群聊（M4）：`-group <gid>` 与 `-peer` 互斥，二选一；群会话目标 `g:{gid}`，
  缓存/去重/水位/重连逻辑与单聊完全复用（缓存文件 `g_<gid>.json`）。

### 5.4 群发送权限与在途边界（M4 已实现）

- 群发送路径在**查重前**先 `AuthorizeSend`（防非成员探测消息存在性）：
  群不存在 → `NotFound`；非当前成员 → `PermissionDenied`；已解散 → `FailedPrecondition`。
  通过后走与单聊完全相同的 `查重 → 领号 → 落库 → 推送` 管线。
- 落库成功后按**当时的**成员列表定向扇出（含发送者，其其他设备多端同步）；
  成员查询/路由/发布失败只降级推送，绝不失败发送——真相已落库，SYNC 兜底。
- **弱一致在途边界**：管理操作（踢人/退群/解散）与在途发送/SYNC/推送允许并发。
  管理事务提交后，新到达的请求立即失权；已通过成员校验但尚未落库/读完/写入 socket
  的在途请求可以正常完成。不把权限校验与消息读写放进同一事务串行化（写热路径代价不值）。
  服务端失权不追回客户端已缓存内容——本地缓存是客户端资产。
- 解散不消耗 seq：解散后发送在鉴权处拒绝，不查重不领号不落库不推送。

## 6. 协议（api/proto/im/v1/im.proto）

- `Envelope{msg_id, type, from, to, content, timestamp_ms, hop(M5), seq}`：系统内唯一消息体。
  `To`：单聊填对方 uid（logic 推导 `p:` 会话键）；群聊直接填 `g:{groupID}`（M4，conv_id 即 To）。
- `Frame{oneof: message / sync_req / sync_resp}`：WS 二进制帧唯一格式。
- `Logic.SendMessage` 返回 `{msg_id, delivered, seq, envelope}`。首次发送和同 ID 重试均携带已提交的消息，使用服务器记录的时间戳和 hop。`Logic.Sync` 检查成员后分页返回相同的消息字段。
  - 群 SYNC（M4）：`conv_id = g:{groupID}`，`CanRead` 只校验**当前成员关系**——
    解散后原成员仍可 SYNC 读历史；退群/被踢后 `PermissionDenied`。
    返回的群消息 `To` 恒为 `g:{groupID}`；单聊保持返回对方 uid。
  - 默认同步调用时，`delivered` 表示本次定向发布至少命中了一个 Gateway 订阅者。单聊只统计接收方，群聊统计任一成员。
  - Gateway 设置内部请求的 `return_after_commit=true`，仅群聊生效。提交后立即返回回执，`delivered=false`，后台独立尝试推送，预算 3 秒。实时帧可能乱序。设备用已结算 SYNC 补齐，发送者凭回执确认落库。详见[压测与决策记录](../../README.md)。
- Logic 通过 Redis Pub/Sub 定向频道 `push:{gwAddr}` 发布 `PushRequest`。单聊和事件沿用
  `user_id`，群消息用 `group_user_ids` 和 `envelope`。两种目标互斥，客户端只收到自己的 WS 帧。
  新 Gateway 兼容旧版逐人群推送。须先升级全部 Gateway，再升级 Logic，回滚顺序相反。
- Gateway 将 Logic 返回的已提交消息作为发送回执转给发送者。
- 发送和同步错误使用 SYSTEM 帧。发送错误携带 `request_msg_id`，同步错误携带 `request_conv_id`。
  `retryable` 控制客户端重试。imcli 先把原始发送请求写入本地待确认目录，再尝试发出。重启后可以用 `/retry <msg_id>` 重发，收到匹配的回执、推送或 SYNC 记录后清理。同步被拒绝时结束当前会话。
- 身份强制：`Envelope.From` 与 `SyncRequest.user_id` 均由 gateway 改写为连接身份，客户端伪造无效。

## 7. 存储

### 7.1 MySQL（消息真相，读扩散时间线）

```sql
messages(
  id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
  conv_id VARCHAR(516) COLLATE utf8mb4_0900_bin NOT NULL, -- 会话键按精确字符匹配
  seq BIGINT NOT NULL,
  msg_id VARCHAR(16) COLLATE utf8mb4_0900_bin NOT NULL,
  hop INT UNSIGNED NOT NULL DEFAULT 0,
  sender VARCHAR(32) NOT NULL,
  content VARCHAR(4096) NOT NULL,
  created_at DATETIME(3) NOT NULL,
  UNIQUE KEY uk_conv_seq (conv_id, seq),   -- 定序防线 + 范围查询索引
  UNIQUE KEY uk_conv_msg (conv_id, msg_id) -- 幂等防线
)
```

- 读扩散：一条消息只存一份，单聊群聊同表；用户侧只存读水位（客户端）。
- `(conv_id, seq)` B+ 树复合索引：范围扫描天然有序，无 filesort。
- 单聊 UID 使用账号登记的拼写。普通单聊使用排序后的 `p:<uidA>:<uidB>`，含 `:` 的 UID 使用 `p2:` 和十六进制编码。群聊使用 `g:<groupID>`。
- `message_seq_slots` 保留已提交与已作废的号位，作为后续写入的约束。后台通过索引扫描待结算号位。
- `message_sync_watermarks` 持久化后台结算边界和迁移前的会话上限，Logic 重启后继续结算未完成的号位。
- 无物理外键（写热路径），引用完整性由鉴权/成员校验层保证。
- users 表 M2.4 随鉴权引入。

群表（M4 已实现，`groups` 是 MySQL 8.0 保留字，SQL 必须反引号）：

```sql
`groups`(
  id CHAR(16) PRIMARY KEY,           -- 服务端 crypto/rand 8 字节 hex
  name VARCHAR(64) NOT NULL,         -- 1~64 个 Unicode 字符
  owner_uid VARCHAR(32) NOT NULL,    -- 单群主，无管理员/转移
  status TINYINT NOT NULL DEFAULT 0, -- 0=active，1=dissolved（只读归档）
  created_at/updated_at DATETIME(3), dissolved_at DATETIME(3) NULL,
  KEY idx_owner_uid (owner_uid)
)
group_members(
  group_id CHAR(16), uid VARCHAR(32), joined_at DATETIME(3),
  PRIMARY KEY (group_id, uid),       -- 只存当前成员关系
  KEY idx_uid_group (uid, group_id)  -- "我加入的群"反查
)
```

- 所有群变更（改名/邀请/踢人/退群/解散）在事务内先 `SELECT ... FOR UPDATE` 锁群行，
  串行化同一群上的并发管理操作；500 人上限（含 owner）在锁内校验，并发邀请不会超限。
- 创建/邀请校验目标用户全部存在，任一不存在整批回滚，无部分写入；重复邀请跳过，返回实际新增数。
- 解散只改 `status/dissolved_at`，**保留**成员行与消息——原成员凭成员行继续拥有只读权限；
  踢人/退群删成员行，立即失去读、写、推送权限。新成员可 SYNC 入群前全部历史（不做时间过滤）。

### 7.2 Redis

- **seq 发号**：`seq:{conv_id}` → INCR，**永不设 TTL**。Lua 两段式：正常路径一次 EVAL
  （-1 哨兵探测键缺失）；恢复时从 MySQL 的最高持久化号位或历史水位初始化。
  撞到已关闭序号时，Redis 计数器向前校正并保留并发领过的更大序号。
- **全局路由表**（M3 已实现）：HASH `route:{uid}`，field=connID（每连接唯一），
  value=`gwAddr|登记/续期毫秒时间戳`，key TTL 30s。
  - 登记、续期及查询使用 Redis 自身时钟。登记和续期刷新 Hash 的 TTL，Gateway 心跳按 TTL/3 续期。
  - 断开 `HDEL` 只删自己的 field——connID 唯一使"误删他人条目"在数据结构层面无法表达，
    比"比较 value 再删"更彻底（无需 CAS）。
  - 登记、心跳和查询在同一个 Lua 脚本内检查并删除过期连接字段。所有设备都下线后，整个键随 TTL 到期。
- 不做消息缓存（量级不需要，见演进方向）。

## 8. 连接管理（gateway）

- 每连接 readPump/writePump 两 goroutine；gorilla/websocket 写不并发安全，
  所有写经 `sendCh`（容量 256）由 writePump 串行化。
- **背压**：trySend 非阻塞，队列满即断开慢消费者——宁可断一条，不拖垮整机。
- 心跳：Ping 30s / Pong 超时 60s（读 deadline 续期）/ 写超时 10s / RPC 超时 3s / 帧上限 64KB。
  应用层心跳而非 TCP keepalive：检测业务假死、保活 NAT 映射、携带续期语义。
- 关闭：sync.Once + close(closeCh) + ws.Close()（唤醒阻塞读）。
- hub 本地路由 `map[uid]map[connID]*conn` + RWMutex（M3 多端共存，不再踢旧登录）；
  deliver 临界区只做快照，锁外扇出到该 uid 所有设备；背压只断慢设备，不拖垮其他设备。
  remove 只删自己（防误删同 uid 其他设备）。[PRODUCTION NOTE] 分片锁推迟到 M4 压测驱动。
- 路由生命周期（M3）：握手成功 → Register（失败即断连，让客户端退避重连，不带病服务）；
  连接存活 → TTL/3 心跳续期；断开 → hub.remove + routes.Remove（失败仅告警，TTL 自愈）。
- 客户端重连（M2.5）：指数退避 + 随机 jitter，防断线风暴；重连后带水位一次性同步。
- 服务端保护（M4 余量，待做）：新建连接准入限流 + 单机连接数上限，宁可拒绝一部分不能全倒。

## 9. 安全（M2.4 已实现）

- 双 token：access JWT（HS256，2h，自包含无状态）走 WS `?token=`；refresh（crypto/rand 32B，30d，
  DB 存 SHA-256 哈希可吊销）走 `/refresh` 轮换。签发及替换哈希在同一行锁事务中完成，准备或写入失败时回滚，并发轮换只有一次成功。
- register/login/refresh 在 logic 的 HTTP 服务（stdlib net/http）；密码 bcrypt cost 10。
- AuthN 在 gateway 握手：本地验签零 IO，失败 401 不升级不分配资源；在线连接 token 过期不踢，重连才需新 token。
- AuthZ 在 logic 每请求：会话成员校验（M2.3 已实现）；群发送/SYNC 权限见 §5.4/§6（M4）。
- [PRODUCTION NOTE] 项：CheckOrigin 校验、gRPC mTLS、密钥不落盘明文、query token 进日志→生产换短期一次性 ticket。

### 9.1 群管理 HTTP API（M4 已实现）

挂在 logic 现有 HTTP 服务（与 register/login/refresh 同端口），`Authorization: Bearer <access_token>`
本地验签；请求体上限 64KB，响应 JSON，错误统一 `{"error":"<code>"}`。消息仍走 WS/gRPC。

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/groups` | 创建群 `{"name","members"}`，创建者自动成为群主并入群；201 |
| GET | `/groups` | 列出我加入的群（含已解散），按创建时间倒序 |
| GET | `/groups/{id}` | 群信息（成员可读；视图字段 id/name/owner_uid/status/created_at/updated_at/dissolved_at，时间 RFC3339，active 时 dissolved_at 为 null） |
| GET | `/groups/{id}/members` | 成员 uid 列表，按 uid 升序 |
| PATCH | `/groups/{id}` | 群主改名 `{"name"}`；204 |
| POST | `/groups/{id}/members` | 群主批量邀请 `{"uids"}`，响应 `{"added":n}` |
| DELETE | `/groups/{id}/members/{uid}` | 群主踢人（不能踢群主）；204 |
| POST | `/groups/{id}/leave` | 普通成员退群（群主不能退，只能解散）；204 |
| POST | `/groups/{id}/disband` | 群主解散，群转只读归档；204 |

- 错误映射：`invalid_name`/`invalid_body` 400；`unauthorized` 401；
  `group_not_found`/`user_not_found`/`not_group_member` 404（非成员按不存在处理，防泄露群存在性）；
  `not_group_owner`/`owner_cannot_leave` 403；`group_dissolved`/`group_full` 409。
- 单群主：无管理员、无角色、无群主转移（M5 之后再议）。解散后所有管理操作 409 `group_dissolved`，
  但原成员仍可读群信息/成员/历史（弱一致在途边界见 §5.4）。

### 9.2 基础通讯录（M4.4）

- 资料与关系由 Logic 的鉴权 HTTP 路由访问。关系以两个排序后的 `users.id` 为主键，双方共用一行。待处理申请记录发起人，只有接收方可以接受或拒绝。发起人处理该申请会收到 `403`。任一方可以移除已建立的关系。
- 申请、处理和移除请求携带当前版本，缺失关系的初始版本为 `0`。主键仲裁同时创建，已有关系使用带版本条件的原子更新。成功转移递增版本，过期或非法转换返回 `409`。冲突或写入响应丢失时，客户端重读状态，由用户决定下一步。旧的接受请求无法处理下一轮申请。
- `GET /contacts` 按联系人 ID 游标分页，筛选好友、收到的申请或发出的申请。`GET /contacts/pending` 返回当前待处理数，`GET /contacts/relationship?uid=...` 查询单对关系，`PUT /contacts/relationship` 提交状态变更。版本和游标以十进制字符串表示。
- 关系提交后，Logic 向双方的在线设备发送 `CONTACTS_UPDATED`。事件仅提示重新读取，MySQL 是关系和申请的权威来源。登录、重连、页面恢复和周期刷新补回错过的事件。移除关系后，双方仍可用原 UID 联系，并可读取已有消息。

## 10. 路线图与状态

| 里程碑 | 内容 | 状态 |
|---|---|---|
| M1 | 骨架：WS 接入 + gRPC 双服务 + 单聊推送 + imcli | ✅ 2026-11-18 |
| M2.1 | Docker MySQL/Redis + messages 表 + store + seq 发号器 | ✅ 2026-11-18 |
| M2.2 | 发送路径编排：查重→领号→落库→推送 + seq 回执 | ✅ 2026-11-18 |
| M2.3 | 同步协议：Frame oneof + Logic.Sync + 游标分页 + 成员校验 | ✅ 2026-11-19 |
| M2.4 | 鉴权：users 表 + register/login/refresh + bcrypt + 双 token + JWT 握手 | ✅ 2026-11-20 |
| M2.5 | 客户端：水位文件 + SYNC 循环 + 连续前缀推进 + **退避重连+jitter** | ✅ 2026-11-20 |
| M2.6 | 端到端验收：故障注入（杀 gateway/断连）零丢消息 + 离线补齐 smoke | ✅ 2026-11-20 |
| M3 | 分布式：Redis 路由表（connID field/TTL 续期/读时过滤）+ 定向 Pub/Sub 推送 + 多端扇出 | ✅ 2026-11-21 |
| M4-群聊 | 群聊：g:conv（≤500 人）+ 群管理 HTTP + 单群主/解散只读 + 按成员定向扇出 + smoke3 | ✅ 2026-11-24 |
| M4.1–M4.4 | 会话摘要、历史分页、实时事件、用户资料与基础通讯录 | 已实现 |
| M4-余量 | **准入限流/连接上限** + Prometheus 压测（2 万连接/P99<100ms） | 待做 |
| M5 | 人机混聊：agent 同协议接入 + @mention 路由 + 流式分片 + hop 防循环 | 待做 |

## 11. 验证标准（每个里程碑必须全过）

1. `go build ./...` + `go vet ./...`
2. 全量 `go test -race -count=2 ./...`（Windows 需 mingw gcc，CGO_ENABLED=1）
3. 集成测试隔离：每测试独占 conv_id/键，清理覆盖**所有**触碰的资源；禁 TRUNCATE/FlushDB
4. smoke 双进程 + **DB 落库断言**（不只 grep 日志；警惕端口占用导致打在旧进程上的假阳性）
5. 环境前置：`docker compose ps` 确认 MySQL/Redis healthy
6. 不 git commit，除非用户明确要求
7. M2.6 故障注入验收（scripts/fault.sh）：gateway/logic 杀进程重启、Redis SIGKILL+删 seq 键、
   MySQL stop/start；断言健康消息恰好落库一次、故障期消息零入库、终态 cache=Redis=DB 水位三方对齐。
   smoke 消息标记每轮唯一（epoch 后缀），防 grep 命中历史假阳性。
8. M3 双实例验收（scripts/smoke2.sh）：gw-1(8081)+gw-2(8083)，bob 双设备分属两实例、
   alice 主设备 + 第二发送设备；断言跨实例投递、接收方/发送方多端同步、路由表 field 分布、
   杀 gw-2 重启后退避重连投递、三台设备水位 == DB 最大 seq、每标记恰好落库一次。
   每设备独立 -dir（两进程不能共享缓存文件）；缓存路径是 -dir/<uid>/<conv>.json 两层。
9. M4 群聊验收（scripts/smoke3.sh）：logic + gw-1(8081) + gw-2(8083)，bob 双设备跨实例、
   carol/dave/alice 各一设备；断言跨实例群扇出、晚入群成员 SYNC 补到入群前历史、
   踢人/退群后在线设备不再收推送且新连接 SYNC 失败（失权）、解散后发送失败**零入库不耗 seq**、
   解散后全部管理操作 409 group_dissolved、原成员仍可 SYNC 读历史、
   每标记恰好落库一次、groups.status=1、被踢/退群成员行删除而留存成员行保留、
   终态 DB MAX(seq)=4 且在线设备水位与之对齐。每设备独立 -dir；启动前断言端口空闲防旧进程假阳性。

## 12. 主要依赖

gorilla/websocket(BSD-2)、redis/go-redis/v9(BSD-2)、grpc(Apache-2.0)、protobuf(BSD-3)、
go-sql-driver/mysql(MPL-2.0)、jmoiron/sqlx(MIT)、golang-jwt/jwt/v5(MIT)、golang.org/x/crypto（bcrypt）。
版本见 [go.mod](../../../../go.mod)。Prometheus 客户端仍在计划中，当前压测由 imload 记录接收端延迟和覆盖率。

**不用**：Gin（stdlib net/http，Go 1.22 路由）、zap（log/slog）、Viper（encoding/json）、
uuid/snowflake（crypto/rand）、Kafka（推送允许丢，同步兜底）。

## 13. 演进方向（明确不实现，面试可讲）

- 万人群推拉结合：只推"有新消息"信令，客户端按水位拉——≤500 人小群直接推即可。
- 分级存储：Redis 缓存每会话最近 N 条 + 拉取上限防穿透——2 万连接量级 MySQL 直查够用。
- 独立状态服务 / IPCONFIG IP 调度 / 一致性哈希路由——路由三方案权衡见面试文档。
- 已读回执、消息搜索、富媒体——非目标。

## 14. 参考资料

- [面试要点-Plato分布式IM模拟面试.md](../../../../面试要点-Plato分布式IM模拟面试.md)：追问话术与估算框架
- [系统设计-10亿流量IM设计要点.md](../../../../系统设计-10亿流量IM设计要点.md)：演进方法论与 trade-off 模板
