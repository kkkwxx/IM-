# 双 Gateway 的 500 人群扇出对照

本页记录 V0 至 V2。当前实现采用多键路由、异步群通知和有界并发，详见[后续版本对照](../../README.md)。

## 决策

优化后的升压、单连接与多发送者对照、30 分钟验证见[500 人群容量实验](group-capacity.md)。

保留分批查询路由与按 Gateway 聚合发布。在线 P99 的三轮中位数从 931.7 ms 降到 89.3 ms，降幅 90.4%。每条群消息的发布次数减少 99.6%。代价是发送确认 P95 的三轮中位数从 48.1 ms 升到 65.4 ms。 这组实验只验证一个 500 人群每秒发一条短消息的场景。

| 实现 | 路由查询批次／消息 | 发布次数／消息 | 在线 P99 三轮中位数 | 最后设备 P95 三轮中位数 |
| --- | ---: | ---: | ---: | ---: |
| 逐人查路由、逐人发布 | 500 | 500 | 931.7 ms | 985.0 ms |
| 批量查路由、逐人发布 | 4 | 500 | 524.9 ms | 558.3 ms |
| 批量查路由、按 Gateway 发布 | 4 | 2 | 89.3 ms | 72.2 ms |

三轮的在线 P99 先下降 43.7%，再下降 83.0%。按每轮的百分位求中位数，未将不同轮次的样本混合计算。发布次数按 Redis 窗口内 `PUBLISH` 增量除以实发条数。路由批次按代码和[真实 Redis 批次测试](../../../../internal/route/route_test.go)推导，脚本已缓存且没有重试时为 128 + 128 + 128 + 116。

## 两次改动各消除了什么开销

1. [路由查询](../../../../internal/route/route.go#L128)继续执行原单键 Lua 脚本，按 Redis 的时钟清理过期连接，按用户去重 Gateway。Pipeline 将连续等待 500 次响应改成等待 4 批响应。脚本缓存失效时只补发返回 `NOSCRIPT` 的项，个别键出错仍保留其余有效路由。每轮仍有 150,000 次成员路由查询，另有约 15,000 次续期和 300 次发号。
2. [Logic](../../../../internal/logic/service.go#L229)在消息提交后读取当前成员列表，按 Gateway 汇总目标。一个用户同时登录两台 Gateway 就出现在两个列表中。同一实例上的多个设备只占一个 UID。[Gateway](../../../../internal/gateway/hub.go#L46)收到一份正文和本机成员列表，继续逐设备非阻塞入队。队列满时只断开慢设备。单聊和事件保持原来的逐人发布方式。

假设群有 U 名成员、P 个有效的用户与 Gateway 配对、G 台涉及的 Gateway、D 台在线设备。热缓存下，扇出阶段串行等待的 Redis 请求批次从 U + P 降为 ⌈U / 128⌉ + G。Redis 仍要扫描 U 个路由键，Logic 需暂存 P 个目标，网关仍需写 D 台设备。这个实验中，500 人均在线且每人一台设备，P = 500，G = 2。群内若只有两人且分属不同 Gateway，聚合不会节省发布次数。

## 消息边界与代价

```mermaid
sequenceDiagram
    participant S as 发送设备
    participant A as Gateway A
    participant L as Logic
    participant M as MySQL
    participant R as Redis
    participant B as Gateway B
    participant D as 接收设备
    S->>A: 群消息
    A->>L: 身份绑定后的 SendMessage
    L->>M: 群发送鉴权、查重
    L->>R: 领号
    L->>M: 原子提交消息和号位
    M-->>L: COMMIT 成功
    par 通知与回执
        L->>M: 读取当前成员
        L->>R: 分批查询成员路由
        L->>R: 各 Gateway 一份定向发布
        R-->>A: A 的成员列表与正文
        R-->>B: B 的成员列表与正文
        B-->>D: 逐设备实时推送
        L-->>A: 已提交消息和订阅命中提示
        A-->>S: 回执
    and 后台结算
        L->>M: 仅推进连续已决前缀
    end
    opt 断线或漏推
        D->>B: 携带本地游标 SYNC
        B->>L: 校验当前成员身份
        L->>M: 查询游标之后的已结算消息
        M-->>L: 有序历史
        L-->>B: 分页结果
        B-->>D: 补齐时间线
    end
```

- **发送确认可能推迟。** 逐人发布时，靠前的发送者可以很早收到自己的副本。批量版要等所有路由返回才开始发布。确认取发送设备第一次看到同 ID 的提交结果，可能早于 RPC 回显。网关实时接收与 RPC 回显之间没有先后保证。
- **一次发布失败会影响一整批成员。** 发布仍在原请求预算内尽力完成。`delivered` 只说明至少一个目标频道有订阅者。实际覆盖率由接收端统计。漏推靠已结算前缀和 SYNC 恢复。当前没有引入额外队列或改变提交契约。
- **权限按成员快照生效。** 踢人事务提交后的新请求不能再向该用户推送。此前已经取到旧成员快照的在途消息仍可完成。每次 SYNC 重新检查权限。
- **升级顺序有约束。** [内部推送协议](../../../../api/proto/im/v1/im.proto#L49)新增 `group_user_ids`。先升级全部 Gateway，再升级 Logic，回滚顺序相反。旧 Gateway 无法识别新列表，会漏掉实时群推送。新 Gateway 仍能读取旧版逐人推送。客户端 WS 帧不携带成员列表。

## 逐轮数据

Windows 同机回环、无 TLS，Go 1.26.4，16 个逻辑处理器，Docker 内运行同一镜像的 MySQL 8.0 与 Redis 7（AOF 开启）。两台 Gateway 各 250 条连接。每轮预热 60 秒再采样 300 秒，单个发送者按固定计划每秒发 1 条 192 字节短文本。每轮 300 条消息，在线延迟取从压测器实际开始发送到其他 499 台设备各自首次收到的时间。每条消息观测 5 秒。同一条消息对应的设备样本存在相关性。

| 版本与轮次 | 发送确认 P95 / P99（ms） | 在线 P95 / P99（ms） | 最后设备 P95（ms） | 100 ms 内收到 |
| --- | ---: | ---: | ---: | ---: |
| 串行 1 | 47.8 / 72.6 | 861.6 / 931.7 | 985.0 | 6.76% |
| 串行 2 | 58.2 / 123.0 | 870.2 / 949.1 | 1026.0 | 7.00% |
| 串行 3 | 48.1 / 68.6 | 855.2 / 919.7 | 972.3 | 6.85% |
| 仅批量 1 | 104.4 / 132.4 | 494.9 / 560.3 | 582.2 | 9.80% |
| 仅批量 2 | 56.8 / 69.3 | 460.8 / 524.9 | 549.4 | 12.80% |
| 仅批量 3 | 47.0 / 52.2 | 456.4 / 521.9 | 558.3 | 13.43% |
| 聚合 1 | 70.8 / 84.3 | 73.0 / 90.0 | 75.3 | 99.67% |
| 聚合 2 | 62.0 / 84.5 | 65.8 / 89.3 | 68.9 | 99.33% |
| 聚合 3 | 65.4 / 75.6 | 69.6 / 79.3 | 72.2 | 100.00% |

9 轮均保持 500 条连接，每轮实发、确认、落库各 300 条。每轮预期的 149,700 次在线投递全部收到，149,700 条设备 SYNC 记录与 MySQL 匹配。调度跳过、超时、重复落库、内容或序号不符、最终缺失均为 0。在线只计每个目标的首个副本，不能据此断言网络上没有重复帧。MySQL 行锁等待和日志等待增量均为 0。

| 三轮范围 | Logic 单核占用 | 两台 Gateway 合计单核占用 | 压测器单核占用 | Logic 采样峰值 RSS | 调度迟到 P99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 串行 | 11.44–12.06% | 11.01–11.92% | 3.16–3.50% | 45.6–47.1 MiB | 1.06–1.63 ms |
| 仅批量 | 6.41–6.74% | 9.15–10.96% | 2.58–3.64% | 46.6–77.0 MiB | 1.28–1.99 ms |
| 聚合 | 0.84–0.96% | 4.03–4.64% | 0.97–1.58% | 46.5–77.1 MiB | 1.29–1.68 ms |

CPU 按测量窗口内首尾两个进程采样的 CPU 时间差除以墙钟时间差估算，100% 表示占满一个逻辑核。每轮统计采样 RSS 最大值，包含运行时保留内存。串行组复用[第二阶段](dual-gateway-baseline.md)的三轮结果，12 月 11 日在同一进程先做过 50 人群预热与采样。12 月 12 日两个新版分别新启进程，直接测 500 人群。批量版首轮期间同机有短时 Go 编译与定向测试，三组未随机交错。结果支持减少串行往返的方向，无法把每毫秒差异精确归给单个组件。

## 恢复验证

[双 Gateway 故障对账](dual-gateway-recovery.md)每轮 6 个用例，连续 3 轮全部通过。其中群聊强杀 Gateway 后，健康设备仍实时收到消息，故障设备漏推 1 条，重连后用原游标补回，随后恢复实时收信。被踢成员在同一连接上能收到单聊标记，未收到后续群消息，群 SYNC 被拒绝。另有[慢设备隔离测试](../../../../internal/gateway/hub_test.go)和[跨网关目标及部分失败测试](../../../../internal/logic/service_test.go)。

## 复算与复跑

保留各组原始 JSONL、环境和构建指纹、进程采样。三组基于 `94af5f1` 及各阶段工作区改动，具体二进制哈希见各目录的 `environment.json`。本机完整日志及容器采样在 `bin/im-baseline/<运行编号>`。

| 版本 | 运行编号 | 原始记录 |
| --- | --- | --- |
| 串行 | `20261211-183009-b295a9` | [serial](../benchmarks/fanout-500/serial/results.jsonl) |
| 仅批量 | `20261212-104625-b247d5` | [batched](../benchmarks/fanout-500/batched/results.jsonl) |
| 聚合 | `20261212-110634-f6724e` | [aggregated](../benchmarks/fanout-500/aggregated/results.jsonl) |

在仓库根目录使用 PowerShell。复算只读原始记录。复跑由脚本创建独立容器并在结束后清理。

```powershell
$data = 'docs/02-优化过程/归档/benchmarks/fanout-500'
./scripts/fanout-report.ps1 -Runs "$data/serial","$data/batched","$data/aggregated" |
    Format-Table Run,Round,Push99,Last95,Publish,Devices,Matched,Missing,Duplicate
./scripts/baseline.ps1 -Plan group -Groups 500 -PeakRepeats 3
./scripts/recovery.ps1 -Count 3
```

要复跑前两组，在独立目录还原基线源码并使用同一压测器。中间版本的[补丁](../benchmarks/fanout-500/batched/route-only.patch)仅用于构建实验程序。

```powershell
$dir = 'bin/repro-' + [guid]::NewGuid().ToString('N').Substring(0, 6)
New-Item -ItemType Directory -Path $dir | Out-Null
git archive -o "$dir/base.zip" 94af5f1 go.mod go.sum api internal cmd/logic cmd/gateway scripts/schema.sql
Expand-Archive -LiteralPath "$dir/base.zip" -DestinationPath $dir
Copy-Item -LiteralPath cmd/imload -Destination "$dir/cmd" -Recurse
Copy-Item -LiteralPath scripts/baseline.ps1 -Destination "$dir/scripts"
& "./$dir/scripts/baseline.ps1" -Plan group -Groups '50,500' -PeakRepeats 3
git apply --directory=$dir --unidiff-zero docs/02-优化过程/归档/benchmarks/fanout-500/batched/route-only.patch
if ($LASTEXITCODE -ne 0) { throw 'Cannot reconstruct batched variant' }
& "./$dir/scripts/baseline.ps1" -Plan group -Groups 500 -PeakRepeats 3
```
