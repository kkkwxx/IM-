# IM 消息内核

Go 实现的即时消息后端，配有终端和网页客户端。当前工作区已有单聊、登录与续期、离线同步、双 Gateway 多端推送和 M4 群聊代码。建议先跑通一条单聊消息，再沿同一条链路看群聊在哪里增加权限检查和成员扇出。

**项目阅读**　[01 架构图与消息流程](docs/01-架构图/README.md) · [02 优化过程与实验记录](docs/02-优化过程/README.md) · [03 面试应对](docs/03-面试应对/README.md)

**双 Gateway、500 人在线群，每秒 150 条群消息通过三轮 5 分钟和一次 30 分钟验证。** 8 个发送者轮发，Windows 同机回环、无 TLS、192 字节短文本。长测实发 269,876 条，在线推送 P99 为 88.5 ms，5 秒内覆盖率 100%，134,668,124 次目标设备投递全部与数据库和 SYNC 匹配。[长测原始记录](docs/02-优化过程/归档/benchmarks/evolution/20261213-134510-9d0c30/results.jsonl)

在 60 个半分钟窗口中，150 条/s 有 15 个窗口的 100 ms 及时率低于 99%，120 条/s 有 5 个。升到 180 条/s 后，5 分钟在线 P99 达 240.1 ms，超过 100 ms 目标。单连接 50 条/s 通过三轮 5 分钟验证。[容量边界和实验条件](docs/02-优化过程/README.md#最终版容量验收)

## 网页客户端

**M4.4 用户资料、找人与通讯录**　已有库执行尚未应用的 [migrate_profiles.sql](scripts/migrate_profiles.sql) 和 [migrate_contacts.sql](scripts/migrate_contacts.sql)，再依次更新 Logic、Gateway 和网页。新库使用 [schema.sql](scripts/schema.sql)。两份迁移都可重复执行，旧账号继续用原用户名登录。未设置昵称或头像时，网页显示用户名或首字头像。

- 点击侧栏自己的头像可编辑昵称、上传或移除头像。昵称最多 32 个字符。头像支持 PNG 和 JPEG，文件最大 2 MiB，最长边 4096 像素，总像素最多 4,194,304。Logic 将图片重新编码为最大 512 × 512 像素的 PNG 并存入 MySQL。拿到头像链接的人可以直接查看。替换或移除后，已缓存的旧图最多保留一小时。
- 「发起私聊」「创建群聊」和「邀请成员」支持按用户名或昵称前缀搜索，每页最多 20 个账号。选中用户后继续用该账号的 UID 发消息或邀请成员，同名昵称和资料更新不会改变原有会话。
- 打开侧栏的通讯录可以查找用户、申请好友、接受或拒绝收到的申请，并从好友列表发起私聊或移除关系。好友双方共用一条关系记录，带版本的状态更新拒绝重复和过期操作。在线通知只提示刷新，离线申请在下次登录时从 MySQL 读回。现有私聊及其历史继续按原 UID 访问。 [状态与接口](docs/02-优化过程/归档/参考/SPEC.md#92-基础通讯录m44)

**M4.3 实时事件**　从 M4.2 升级时重新构建 Logic、Gateway 和网页即可，无需数据库迁移。先更新 Logic，再更新所有 Gateway，最后部署网页。跨实例推送要求各 Gateway 使用不同的 `gateway.addr`，并连接同一 Redis。

- 群变更和本人的阅读位置、置顶、免打扰在事务提交后通过 WebSocket 通知在线设备。网页收到通知后重新读取服务器状态。事件本身不写入聊天记录。断线重连、页面重新可见或获得焦点时重新校准，空闲时会话列表与当前群成员每 60 秒刷新一次，当前会话每 30 秒执行一次增量同步。
- 绿色圆点表示在线。每个连接最多订阅 100 个已有私聊及当前一个活跃群，优先显示当前私聊和置顶会话。无绿点也可能表示未订阅。同一用户最后一台设备正常退出时通知离线。Gateway 异常退出时，路由最多约 30 秒过期，在线状态还可能需要等待下一轮 30 秒校准。
- 输入提示只发送会话 ID 和输入状态，客户端持续输入时每 3 秒最多更新一次。发送、失焦、切换会话或停止输入时清除，对端 5 秒未收到续报会自动隐藏。群输入提示仅在当前打开该群的窗口显示。
- 在右侧详情的「本次登录提醒」中可分别开启消息提示音和桌面通知。默认关闭，刷新网页或退出后需重新开启。桌面通知需要浏览器授权，不包含消息正文。本人消息、免打扰会话和正在前台查看的会话不触发提醒。

**M4.2 历史分页**　重建并重启 Logic，在 `web` 目录运行 `npm ci` 更新依赖。基于 M4.1 的数据库无需新增表。首次打开新版网页时，Dexie 会自动升级旧 IndexedDB，把消息拆成按会话和序号索引的独立记录，保留草稿与待确认消息。升级时请关闭仍在使用旧版本的标签页。

网页打开会话默认取最近 50 条，向上滚动至距顶部 300 像素内再加载一页。优先使用本地缓存的完整页面，缺页时请求 `GET /messages/history?conv_id=...&before_seq=...&limit=50`。省略 `before_seq` 表示从最新页开始。服务端只返回已结算消息，排除边界，按序号升序返回，单页上限 100 条。只有最新页可以建立新的同步起点，向前翻页不会推进 WebSocket 同步水位。

React Virtuoso 只渲染可视区域附近的消息。浏览旧消息时点击「回到最新」或「有新消息」跳到底部。内存最多保留 10 个消息窗口，非当前窗口最多 200 条。当前窗口保留本次加载的内容，切走后再裁剪。浏览器按估算的消息体积定期清理最久未使用的会话缓存，默认预算约 100 MiB，清理时保留草稿与发件箱。

**M4.1 升级**　新库直接使用 [schema.sql](scripts/schema.sql)。已有 M4 库先在目标数据库执行一次 [migrate_inbox.sql](scripts/migrate_inbox.sql)，再重启新版 Logic。脚本只创建 `inbox_settings` 表，可重复运行。旧版本没有阅读位置，首次使用时可见历史中其他人发送的消息会计入未读，包括入群前可见的历史。

网页通过 `GET /inbox` 合并私聊和群聊，每页最多 100 条，按返回的 `next_cursor` 继续请求。网页合并各页后优先显示置顶会话，分区内按最新消息时间倒序，空群使用创建时间。摘要最多 160 个字符。终端仍可使用 `GET /conversations`。

页面可见、聊天滚动到底部且历史同步到对应位置时，网页通过 `PATCH /inbox` 上报阅读进度。请求体包含 `conv_id`，可分别更新十进制字符串 `read_seq`、布尔值 `pinned` 和 `muted`。阅读位置单调递增，只对本人同步。打开右上角会话详情可设置置顶和消息免打扰。免打扰保留灰色未读数，不计入标签页标题提醒。

用浏览器打开本地的 [交互式流程图](docs/01-架构图/图解/im-flow.html)，可从登录、发消息一路跟到缺号结算和同步。每章末尾都列出了对应的源码入口。

网页支持注册、登录、私聊、群聊、群管理、实时收发、断线同步和本地消息恢复。先按下方步骤启动 MySQL、Redis、Logic 和 Gateway，再用 Node.js 22.18+ 启动前端。

```powershell
Set-Location web
npm ci
npm run dev
```

打开 [本地 IM 工作台](http://127.0.0.1:5173)。普通窗口和无痕窗口可分别登录两个账号，在任一窗口点「发起私聊」，搜索并选择对方的账号。点击聊天页右上角的连接状态可查看同步水位和待确认消息数。

前端使用 React、TypeScript 和 Vite。HTTP 请求经 `/api` 转发到 Logic，`/ws` 转发到 Gateway。WebSocket 直接使用仓库里的 [Protobuf 契约](api/proto/im/v1/im.proto)。端口自定义时，在启动前端的 PowerShell 窗口设置 `IM_LOGIC_HTTP` 和 `IM_GATEWAY_WS`。

在 `web` 目录运行 `npm test` 检查前端协议和会话状态，运行 `npm run build` 生成 `web/dist`。使用 `npm run preview` 时仍可连接本机 Go 服务。部署静态产物时，由同源入口移除 `/api` 前缀后转发给 Logic，并将 `/ws` 升级请求转发给 Gateway。对外服务使用 HTTPS/WSS，访问日志应去除握手 URL 的查询参数。

在会话列表顶部点击「创建群聊」，成员用户名每行一个。群详情显示群 ID 和成员名单。群主可邀请、移出成员、修改群名和解散群，普通成员可退出。新成员可读加入前的历史，解散后仍在群内的成员只读。网页收到退群、被移出或群同步权限拒绝通知时先隐藏群聊，确认失去成员资格后清除对应群的本地记录。

登录态只保存在当前标签页。IndexedDB 按服务环境、账号和会话保存已加载的消息、同步水位、草稿及待确认记录。发送前先保存消息，刷新后打开会话会增量同步。若仍未确认，可点「重试」沿用原消息 ID。网页不会自动重发，也不导入终端的缓存文件。「已发送」表示服务端已保存。

退出登录不会清除本机聊天缓存，公共设备建议使用无痕窗口。清除站点数据会一并删除未发出的草稿和待确认记录。若在相同地址更换数据库，启动或构建前请更换环境变量 `IM_CACHE_SCOPE`，避免混用旧登录态与同步水位。

## 本地启动

下面从仓库根目录在 Windows PowerShell 执行。需要 [go.mod](go.mod) 声明的 Go 1.26.4，以及可运行 Linux 容器的 Docker Desktop 和 Docker Compose。Compose 负责 MySQL 和 Redis，Go 进程在 Windows 上运行。 [Compose 配置](docker-compose.yml)

```powershell
docker compose up -d --wait
docker compose ps
New-Item -ItemType Directory -Force bin | Out-Null
go build -o ./bin/logic.exe ./cmd/logic
go build -o ./bin/gateway.exe ./cmd/gateway
go build -o ./bin/imcli.exe ./cmd/imcli
```

MySQL 仅在初始化空数据卷时自动导入 `schema.sql`。升级已有数据卷时，先停止所有旧版 Logic，等在途写入结束，再执行下面的命令。它会补建缺失表，并按已有消息的最大 `seq` 初始化各会话的已结算水位。导入后启动新版 Logic。 [数据库定义](scripts/schema.sql) · [初始化常见问题](docs/02-优化过程/归档/参考/PITFALLS.md#e2-schema-改了但库里没有新表)

```powershell
docker compose exec -T mysql sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot --database=$MYSQL_DATABASE < /docker-entrypoint-initdb.d/schema.sql'
Get-Content -Raw ./scripts/migrate_conversation_ids.sql | docker compose exec -T mysql sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot --database=$MYSQL_DATABASE'
Get-Content -Raw ./scripts/migrate_direct_discovery.sql | docker compose exec -T mysql sh -c 'MYSQL_PWD=$MYSQL_ROOT_PASSWORD mysql -uroot --database=$MYSQL_DATABASE'
```

升级后一起重启 Logic、Gateway 和 imcli。如果旧版本的本地水位曾跳过晚提交的消息，或缓存里混入了其他会话的消息，可以先移走该会话的缓存文件并保留备份，再重新同步历史。

单聊的 `-user` 和 `-peer` 使用账号登记的 UID 拼写。新版客户端和服务端为 UID 含 `:` 的单聊使用 `p2:` 会话键，会话键按精确字符比较。旧版使用别名拼写或歧义分隔符写入的历史行仍在库中，迁移到规范会话前需确认原始双方及是否存在重叠的序号。

发送结果待确认时，输入 `/retry <msg_id>`。imcli 会在发送前把原消息保存到本地。重新打开同一会话后，终端会列出待确认项，收到匹配的成功回执或 SYNC 记录后清理。请保留原来的 `-dir`。使用密码时，`-http` 标识服务环境；使用 `-token` 跨 Gateway 恢复时，显式传入同一个 `-http`。本地待确认文件需要支持硬链接的文件系统，如 NTFS 或 ext4。

Bob 在新设备上可以先列出自己的单聊，再用返回的对端 UID 打开会话。列表按会话 ID 分页，首条消息完成后台序号结算后可见。群列表沿用 `GET /groups`。

```powershell
./bin/imcli.exe -user learnbob -password im-local-demo-only -list
./bin/imcli.exe -user learnbob -password im-local-demo-only -peer learnalice
```

在两个 PowerShell 窗口里分别运行 `./bin/logic.exe` 和 `./bin/gateway.exe`。默认配置的认证 HTTP 端口为 `8082`，Gateway WebSocket 地址为 `ws://127.0.0.1:8081/ws`。双实例实验需要再开一个窗口运行 `./bin/gateway.exe -config ./configs/config.gw2.json`，第二个 Gateway 监听 `8083`。 [默认配置](configs/config.json) · [第二个 Gateway](configs/config.gw2.json)

首次演示可注册两个本地用户，然后在两个窗口里分别运行最后两条命令。双方看到连接和同步日志后，在任意一端输入一行消息。

```powershell
foreach ($user in 'learnalice', 'learnbob') {
    $body = @{ username = $user; password = 'im-local-demo-only' } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8082/register -ContentType 'application/json' -Body $body
}
./bin/imcli.exe -user learnbob -peer learnalice -password im-local-demo-only
./bin/imcli.exe -user learnalice -peer learnbob -password im-local-demo-only
```

## 验证现有功能

`go test ./...` 会在缺少对应环境变量时跳过 MySQL 或 Redis 集成测试。启动本地依赖并准备好表后，在单独的 PowerShell 窗口使用本地配置显式启用集成测试。Windows 的 `go test -race -count=2 ./...` 还需要 `CGO_ENABLED=1` 和可用的 C 编译器。 [项目验收标准](docs/02-优化过程/归档/参考/SPEC.md#11-验证标准每个里程碑必须全过)

```powershell
go test ./...
go vet ./...

$config = Get-Content -Raw ./configs/config.json | ConvertFrom-Json
$env:IM_TEST_MYSQL_DSN = $config.logic.mysql_dsn
$env:IM_TEST_REDIS_ADDR = $config.logic.redis_addr
go test -count=1 ./...
```

热点群对比使用同一组 MySQL、Redis 环境变量。每轮由 8 个并发发送者发 96 条消息，日志记录落库和扇出的 P95，以及最后一条落库到结算追平的时间。

```powershell
$env:IM_TEST_GROUP_LOAD = '1'
go test -v -count=3 ./internal/logic -run '^TestGroupLoadDistribution$'
Remove-Item Env:IM_TEST_GROUP_LOAD
```

双 Gateway 实验可在 Windows PowerShell 中独立运行。脚本会构建所需程序并创建临时 MySQL、Redis 容器。实验步骤和历次结果见[优化过程记录](docs/02-优化过程/README.md)。

```powershell
./scripts/recovery.ps1 -Count 3
./scripts/baseline.ps1 -Plan group -Groups 500 -PeakRepeats 3
```

[早期容量实验](docs/02-优化过程/归档/阶段报告/group-capacity.md)与[最新验收](docs/02-优化过程/README.md#最终版容量验收)均固定两台 Gateway 各 250 条连接。8 个发送者通过 30 分钟实测的计划速率从 80 提高到 150 条/s。可通过 `-GroupRates '120,150'` 设置全群速率阶梯，`-GroupSenders 8` 设置轮发人数。

以下端到端脚本从 Windows Git Bash 运行，使用预先构建的 `bin/*.exe`、本地 Compose 依赖和开发配置。先让 MySQL、Redis 就绪，停止手动启动的 Logic 和 Gateway，确保 `8081`、`8082`、`8083`、`9002` 空闲，再逐个运行脚本。

| Git Bash 命令 | 主要检查 |
| --- | --- |
| `bash scripts/smoke.sh` | 单聊在线推送、客户端重启续传、离线补齐和 Gateway 重连。 [脚本](scripts/smoke.sh) |
| `bash scripts/smoke2.sh` | 双 Gateway 跨实例推送、收发两侧多设备同步、路由登记和重连。 [脚本](scripts/smoke2.sh) |
| `bash scripts/smoke3.sh` | 群聊跨实例扇出、晚入群补历史、踢人和退群后的权限、解散后只读。 [脚本](scripts/smoke3.sh) |
| `bash scripts/fault.sh` | 本地进程和容器故障演练，会重启 Gateway、Logic、Redis 和 MySQL。 [脚本](scripts/fault.sh) |

## 跟一条消息读代码

1. **接入**。Gateway 在 `/ws` 握手时校验 access token，将连接登记到本机 Hub 和 Redis 路由表。收到消息后用连接身份填写 `From`，再通过 gRPC 调用 `Logic.SendMessage`。 [握手和路由](internal/gateway/server.go) · [消息处理](internal/gateway/conn.go)
2. **持久化**。Logic 根据收发双方算出单聊会话 ID，按 `(conv_id, msg_id)` 查重，向 Redis 申请该会话的 `seq`，再写入 MySQL。群消息使用 `g:<id>` 作为会话 ID，并在查重前检查发送权限。 [Logic](internal/logic/service.go) · [发号器](internal/seq/allocator.go) · [消息存储](internal/store/messages.go)
3. **在线推送和发送回执**。落库后，Logic 查询目标用户的在线路由，按 Gateway 实例向 Redis Pub/Sub 发布消息。订阅到消息的 Gateway 转发给本地连接。接收发送请求的 Gateway 在 gRPC 返回后把带 `seq` 的结果回显给发送连接。 [推送通道](internal/pubsub/pubsub.go) · [本地 Hub](internal/gateway/hub.go)
4. **重连和补历史**。客户端从本地缓存读出水位，发送 `SYNC` 请求。Gateway 写入连接身份，Logic 检查读权限，从 MySQL 分页查询 `since < seq <= 已结算水位` 的消息，客户端合并结果并更新缓存。 [同步服务](internal/logic/service.go) · [后台结算](internal/store/settlement.go) · [本地缓存](cmd/imcli/cache.go)

带着三个问题对照实现和测试。

- 发号成功但写库失败，或者较大的 `seq` 先提交时，客户端何时可以推进水位？ [发号器](internal/seq/allocator.go) · [缓存测试](cmd/imcli/cache_test.go)
- `SendMessageResponse.Delivered` 和 Gateway 回显各由哪一段代码决定？接收设备离线或推送失败时，接收端下一步怎么拿到消息？ [协议](api/proto/im/v1/im.proto) · [发送流程图](docs/01-架构图/图解/flow-single-chat.svg)
- 群成员被踢、退群或群解散时，发送、同步历史和已在途推送各在什么时点检查权限？ [群服务](internal/group/service.go) · [群聊流程图](docs/01-架构图/图解/flow-group-chat.svg) · [权限边界](docs/02-优化过程/归档/参考/SPEC.md#54-群发送权限与在途边界m4-已实现)

系统结构与历史设计可对照 [架构图](docs/01-架构图/README.md) 和 [项目规格](docs/02-优化过程/归档/参考/SPEC.md)。
