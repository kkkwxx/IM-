# 01 架构图与消息流程

**01 架构图** · [02 优化过程](../02-优化过程/README.md) · [03 面试应对](../03-面试应对/README.md)

从 Alice 发出一条消息，到 Bob 换设备后找回这条消息，沿途要回答三个问题。谁确认写入成功？谁把消息送到在线设备？漏掉一次推送后怎样补齐？

在本地可以用浏览器打开 [交互式流程图](图解/im-flow.html)，点击组件查看调用过程。最后一节能逐步演练第一条消息为什么拿到序号 2。

## 先看全局

```mermaid
flowchart TB
    A["Alice · 网页或终端"] <-->|WebSocket| GA["Gateway A"]
    B["Bob · 网页或终端"] <-->|WebSocket| GB["Gateway B"]
    A -->|HTTP 登录与会话列表| L
    GA -->|gRPC 发送与同步| L["Logic · 鉴权、写入、同步"]
    GB -->|gRPC 发送与同步| L
    L -->|事务提交与历史查询| M[("MySQL · 正文、号位、结算水位")]
    L -->|领号、查路由、发布| R[("Redis · 计数器、连接路由、Pub/Sub")]
    R -.->|A 的频道| GA
    R -.->|B 的频道| GB
```

两台 Gateway 职责相同。图中为简洁只画了 Alice 的 HTTP 请求。两个用户可以在任意网关连接，同一账号的多台设备也可以分布在不同网关。

| 环节 | 发生了什么 | 对应代码 |
| --- | --- | --- |
| 登录与建连 | 客户端向 Logic 换取凭证。Gateway 在握手时确认 UID，登记连接并定期续约。 | [认证](../../internal/auth/http.go) · [接入](../../internal/gateway/server.go) |
| 准备发送 | 客户端保存待确认消息，生成稳定的 `msg_id`。Gateway 用连接身份填写发送者。 | [终端待确认记录](../../cmd/imcli/outbound.go) · [收帧](../../internal/gateway/conn.go) |
| 提交 | Logic 校验权限和消息 ID，向 Redis 申请会话序号，在同一个 MySQL 事务中写号位和正文。 | [发送逻辑](../../internal/logic/service.go) · [持久化](../../internal/store/messages.go) |
| 在线投递 | Logic 查询目标所在的网关，向对应 Redis 频道发布。各网关只写本机目标设备的连接。 | [路由](../../internal/route/route.go) · [发布](../../internal/pubsub/pubsub.go) · [本机分发](../../internal/gateway/hub.go) |
| 找回历史 | 网页通过 HTTP 收件箱发现会话，设备用 WebSocket 发起 SYNC。服务端检查权限，按序号分页返回已结算的消息。 | [收件箱](../../internal/store/inbox.go) · [结算](../../internal/store/settlement.go) · [网页同步](../../web/src/chat.ts) |

## 单聊和群聊在哪里分开

| | [单聊流程图](图解/flow-single-chat.svg) | [群聊流程图](图解/flow-group-chat.svg) |
| --- | --- | --- |
| 会话 | 用双方 UID 生成稳定的会话键 | 使用 `g:群ID`，成员共享一份历史 |
| 发送前 | 校验对端账号 | 先取得群发送名额，再校验群状态和成员资格 |
| 提交后 | 尝试发布给双方的设备，再返回 RPC 结果 | Gateway 请求提交后返回，后台查询成员并按网关批量发布 |
| 漏推后 | 参与者按各自的游标补拉 | SYNC 重新检查当前读权限，退群者不能再拉取 |

群聊在热点群中放大了**在线写入次数**。500 个用户各一台设备，均分在两台网关。每条消息写一份正文，正常情况下向两个网关各发布一次，再由网关分别写入连接。发送设备还会收到回执，压测只把另外 499 台设备计为接收目标。

## 跟一条群消息走完提交、通知和同步

```mermaid
sequenceDiagram
    participant S as 发送设备
    participant A as Gateway A
    participant L as Logic
    participant DB as MySQL
    participant R as Redis
    participant B as Gateway B
    participant D as 接收设备
    S->>A: WS 发送，携带稳定的 msg_id
    A->>L: 用连接身份覆盖发送方，请求提交回执
    alt 群发送并发已满
        L-->>A: Unavailable，尚未领号
        A-->>S: 携带原 ID 的可重试系统帧
    else 已取得名额，鉴权通过，首次发送
        L->>DB: 校验群状态和成员，再查重
        L->>R: 按会话领号 N
        L->>DB: 同一事务写号位和正文
        DB-->>L: COMMIT
        par 提交回执
            L-->>A: 已持久化的消息及 N
            A-->>S: 可确认发送
        and 尽力通知
            L->>DB: 取此刻的群成员
            L->>R: 批量查路由，每台网关一个 PUBLISH
            R-->>B: 本机 UID 列表与正文
            B-->>D: 共用编码，设备队列独立
        and 后台结算
            L->>DB: 只推进已提交或已作废的连续号位
        end
        D->>B: SYNC，携带已确认的历史游标
        B->>L: 校验当前读权限
        L->>DB: 查询游标之后、结算水位以内的消息
        L-->>B: 按 seq 排序的分页结果
        B-->>D: 按会话和 seq 合并
    end
```

图示为新消息的成功路径和过载分支。相同 ID 重试仍要通过当前权限检查。命中同一发送者、同一正文时复用原序号，内容或发送者不一致时拒绝。并发查重都未命中的情况由 MySQL 唯一索引裁决。发送端可能先收到自己的推送副本，也可能先收到回执。两者不能重复显示。

## 断线、乱序和缺号怎么恢复

假设 Bob 已经同步到 9，下一次只看到 11。10 可能还在提交，也可能已回滚。若直接把游标推进到 11，迟到的 10 就可能永远被跳过。

```mermaid
flowchart TD
    A["设备游标 9，先收到推送 11"] --> B["保存 11，发起 SYNC，since = 9"]
    B --> C{"10 的号位已确定？"}
    C -->|尚未确定| D["已结算水位保持 9，设备稍后再拉"]
    D --> B
    C -->|10 已提交| E["返回 10 和 11"]
    C -->|宽限期后结算任务先作废 10| F["只返回 11，迟到的 10 无法写入"]
    E --> G["按会话和序号去重，补齐后推进到 11"]
    F --> G
```

服务端按会话维护 `settled_seq`。它表示此前每个序号都已经提交或作废。SYNC 只查 `since < seq ≤ settled_seq` 的正文。若推送丢的是最后一条，客户端也可能看不到缺口，所以重连和定期同步都很重要。

**亲自验证**　执行 `./scripts/recovery.ps1 -Count 1`，观察 `late_commit` 与 `aborted_slot` 两条分支。再看 [02 优化过程](../02-优化过程/README.md)，了解怎样缩短推送等待，同时保留这两条恢复路径。
