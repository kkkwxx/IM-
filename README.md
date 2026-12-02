# IM 消息内核

Go 实现的即时消息后端，配有终端和网页客户端。当前工作区已有单聊、登录与续期、离线同步、双 Gateway 多端推送和 M4 群聊代码。建议先跑通一条单聊消息，再沿同一条链路看群聊在哪里增加权限检查和成员扇出。

## 网页客户端

用浏览器打开本地的 [交互式流程图](docs/im-flow.html)，可从登录、发消息一路跟到缺号结算和同步。每章末尾都列出了对应的源码入口。

网页支持注册、登录、私聊、群聊、群管理、实时收发、断线同步和本地消息恢复。先按下方步骤启动 MySQL、Redis、Logic 和 Gateway，再用 Node.js 22.18+ 启动前端。

```powershell
Set-Location web
npm ci
npm run dev
```

打开 [本地 IM 工作台](http://127.0.0.1:5173)。普通窗口和无痕窗口可分别登录两个账号，在任一窗口点「发起私聊」并输入对方登记的用户名。点击聊天页右上角的连接状态可查看同步水位和待确认消息数。

前端使用 React、TypeScript 和 Vite。HTTP 请求经 `/api` 转发到 Logic，`/ws` 转发到 Gateway。WebSocket 直接使用仓库里的 [Protobuf 契约](api/proto/im/v1/im.proto)。端口自定义时，在启动前端的 PowerShell 窗口设置 `IM_LOGIC_HTTP` 和 `IM_GATEWAY_WS`。

在 `web` 目录运行 `npm test` 检查前端协议和会话状态，运行 `npm run build` 生成 `web/dist`。使用 `npm run preview` 时仍可连接本机 Go 服务。部署静态产物时，由同源入口移除 `/api` 前缀后转发给 Logic，并将 `/ws` 升级请求转发给 Gateway。对外服务使用 HTTPS/WSS，访问日志应去除握手 URL 的查询参数。

在会话列表顶部点击「创建群聊」，成员用户名每行一个。群详情显示群 ID 和成员名单。群主可邀请、移出成员、修改群名和解散群，普通成员可退出。新成员可读加入前的历史，解散后仍在群内的成员只读。网页每 10 秒刷新群列表与打开的成员列表，收到群同步权限拒绝时先隐藏群聊。确认退群或被移出后清除对应群的本地记录。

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

MySQL 仅在初始化空数据卷时自动导入 `schema.sql`。升级已有数据卷时，先停止所有旧版 Logic，等在途写入结束，再执行下面的命令。它会补建缺失表，并按已有消息的最大 `seq` 初始化各会话的已结算水位。导入后启动新版 Logic。 [数据库定义](scripts/schema.sql) · [初始化常见问题](docs/PITFALLS.md#e2-schema-改了但库里没有新表)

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

`go test ./...` 会在缺少对应环境变量时跳过 MySQL 或 Redis 集成测试。启动本地依赖并准备好表后，在单独的 PowerShell 窗口使用本地配置显式启用集成测试。Windows 的 `go test -race -count=2 ./...` 还需要 `CGO_ENABLED=1` 和可用的 C 编译器。 [项目验收标准](docs/SPEC.md#11-验证标准每个里程碑必须全过)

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

端到端脚本从 Windows Git Bash 运行，使用预先构建的 `bin/*.exe`、本地 Compose 依赖和开发配置。先让 MySQL、Redis 就绪，停止手动启动的 Logic 和 Gateway，确保 `8081`、`8082`、`8083`、`9002` 空闲，再逐个运行脚本。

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
- `SendMessageResponse.Delivered` 和 Gateway 回显各由哪一段代码决定？接收设备离线或推送失败时，接收端下一步怎么拿到消息？ [协议](api/proto/im/v1/im.proto) · [发送流程图](docs/flow-single-chat.svg)
- 群成员被踢、退群或群解散时，发送、同步历史和已在途推送各在什么时点检查权限？ [群服务](internal/group/service.go) · [群聊流程图](docs/flow-group-chat.svg) · [权限边界](docs/SPEC.md#54-群发送权限与在途边界m4-已实现)

整体结构和后续里程碑可对照 [架构图](docs/architecture.svg) 和 [项目规格](docs/SPEC.md)。
