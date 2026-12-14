package route

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"
)

// DefaultTTL 路由条目存活时间；gateway 心跳按 TTL/3 续期，崩溃后最迟 TTL 过期。
const DefaultTTL = 30 * time.Second

// PresenceChannel 只传发生变化的 uid。接收方必须重新校验订阅权限、查询状态。
const PresenceChannel = "im:presence:changed"

// Table 全局连接路由表：uid → {connID → gateway 实例}。
// 结构：HASH route:{uid}，field=connID（每连接唯一），value="gwAddr|登记/续期毫秒时间戳"。
// connID 唯一使"各删各的 field"天然安全——误删竞态在数据结构层面就无法表达。
type Table struct {
	rdb *redis.Client
	ttl time.Duration
}

func New(rdb *redis.Client, ttl time.Duration) *Table {
	return &Table{rdb: rdb, ttl: ttl}
}

func key(uid string) string { return "route:" + uid }

// 心跳和查询都在 Redis 内按同一时钟清除过期 field。一个设备持续续期时，
// 同一 uid 下崩溃连接留下的 field 也会回收；无活跃设备时整个 key 由 TTL 回收。
var routesScript = redis.NewScript(`
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local ttl = tonumber(ARGV[1])
local op = ARGV[2]
local entries = redis.call('HGETALL', KEYS[1])
local gateways = {}
local active = 0
for i = 1, #entries, 2 do
  local gateway, timestamp = string.match(entries[i+1], '^(.+)|(%d+)$')
  if not timestamp or tonumber(timestamp) <= now - ttl then
    redis.call('HDEL', KEYS[1], entries[i])
  else
    active = active + 1
    if not op then gateways[gateway] = true end
  end
end
if op == 'register' then
  redis.call('HSET', KEYS[1], ARGV[5], ARGV[6] .. '|' .. now)
  redis.call('PEXPIRE', KEYS[1], ttl)
  if active == 0 then redis.call('PUBLISH', ARGV[3], ARGV[4]) end
  return 1
elseif op == 'remove' then
  local removed = redis.call('HDEL', KEYS[1], ARGV[5])
  if active == 1 and removed == 1 then redis.call('PUBLISH', ARGV[3], ARGV[4]) end
  return removed
end
local result = {}
for gateway in pairs(gateways) do table.insert(result, gateway) end
return result
`)

func (t *Table) Register(ctx context.Context, uid, connID, gwAddr string) error {
	return routesScript.Run(ctx, t.rdb, []string{key(uid)}, t.ttl.Milliseconds(), "register", PresenceChannel, uid, connID, gwAddr).Err()
}

func (t *Table) Renew(ctx context.Context, uid, connID, gwAddr string) error {
	return t.Register(ctx, uid, connID, gwAddr)
}

// Remove 只删自己连接的 field，不碰同 uid 其他设备/其他 gateway 的条目。
func (t *Table) Remove(ctx context.Context, uid, connID string) error {
	return routesScript.Run(ctx, t.rdb, []string{key(uid)}, t.ttl.Milliseconds(), "remove", PresenceChannel, uid, connID).Err()
}

// 最近续期的设备可能已断开，剩余 field 可能全部过期，不能只看 key 是否存在。
var onlineScript = redis.NewScript(`
local clock = redis.call('TIME')
local cutoff = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000) - tonumber(ARGV[1])
local result = {}
for i, key in ipairs(KEYS) do
  result[i] = 0
  for _, entry in ipairs(redis.call('HVALS', key)) do
    local timestamp = string.match(entry, '^.+|(%d+)$')
    if timestamp and tonumber(timestamp) > cutoff then
      result[i] = 1
      break
    end
  end
end
return result
`)

func (t *Table) Online(ctx context.Context, uids []string) (map[string]bool, error) {
	states := make(map[string]bool, len(uids))
	if len(uids) == 0 {
		return states, nil
	}
	keys := make([]string, len(uids))
	for i, uid := range uids {
		keys[i] = key(uid)
	}
	flags, err := onlineScript.Run(ctx, t.rdb, keys, t.ttl.Milliseconds()).Int64Slice()
	if err != nil {
		return nil, err
	}
	for i, uid := range uids {
		states[uid] = flags[i] != 0
	}
	return states, nil
}

// Lookup 返回 uid 的有效连接所在 gateway 集合（排序去重）。
func (t *Table) Lookup(ctx context.Context, uid string) ([]string, error) {
	gws, err := routesScript.Run(ctx, t.rdb, []string{key(uid)}, t.ttl.Milliseconds()).StringSlice()
	if err != nil {
		return nil, err
	}
	sort.Strings(gws)
	return gws, nil
}

// Redis 单实例。每个脚本处理至多 128 个键，共用一次服务器时钟。
// pcall 把坏键隔离在对应位置，离线用户也保留一个空数组，避免投错人。
var lookupBatch = redis.NewScript(`
local clock = redis.call('TIME')
local cutoff = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000) - tonumber(ARGV[1])
local result = {}
for i, key in ipairs(KEYS) do
  local entries = redis.pcall('HGETALL', key)
  if entries.err then
    result[i] = entries
  else
    local gateways = {}
    local seen = {}
    for j = 1, #entries, 2 do
      local gw, timestamp = string.match(entries[j+1], '^(.+)|(%d+)$')
      if not timestamp or tonumber(timestamp) <= cutoff then
        redis.call('HDEL', key, entries[j])
      elseif not seen[gw] then
        seen[gw] = true
        table.insert(gateways, gw)
      end
    end
    result[i] = gateways
  end
end
return result
`)

// LookupMany 每个 pipeline 最多 4 个脚本，失败时保留其他用户的结果。
func (t *Table) LookupMany(ctx context.Context, uids []string) (map[string][]string, error) {
	const batchSize = 128
	out := make(map[string][]string, len(uids))
	var firstErr error
	for batch := range slices.Chunk(uids, 4*batchSize) {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		keys := make([]string, len(batch))
		for i, uid := range batch {
			keys[i] = key(uid)
		}
		pipe := t.rdb.Pipeline()
		var cmds []*redis.Cmd
		for chunk := range slices.Chunk(keys, batchSize) {
			cmds = append(cmds, lookupBatch.EvalSha(ctx, pipe, chunk, t.ttl.Milliseconds()))
		}
		// Exec 仅报告首错，按命令检查并只重试缺脚本的批次。
		_, _ = pipe.Exec(ctx)
		for i, cmd := range cmds {
			if redis.HasErrorPrefix(cmd.Err(), "NOSCRIPT") {
				cmds[i] = lookupBatch.Eval(ctx, pipe, keys[i*batchSize:min((i+1)*batchSize, len(keys))], t.ttl.Milliseconds())
			}
		}
		if pipe.Len() > 0 {
			_, _ = pipe.Exec(ctx)
		}
		for i, cmd := range cmds {
			chunk := batch[i*batchSize : min((i+1)*batchSize, len(batch))]
			if err := decodeRoutes(cmd, chunk, out); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return out, firstErr
}

func decodeRoutes(cmd *redis.Cmd, uids []string, out map[string][]string) error {
	rows, err := cmd.Slice()
	if err != nil {
		return err
	}
	if len(rows) != len(uids) {
		return fmt.Errorf("route rows: got %d, want %d", len(rows), len(uids))
	}
	var firstErr error
	for i, row := range rows {
		if failure, ok := row.(error); ok {
			if firstErr == nil {
				firstErr = failure
			}
			continue
		}
		values, ok := row.([]any)
		if !ok {
			return fmt.Errorf("unexpected route row %T", row)
		}
		if len(values) == 0 {
			continue
		}
		gws := make([]string, len(values))
		for j, value := range values {
			gw, ok := value.(string)
			if !ok {
				return fmt.Errorf("unexpected gateway %T", value)
			}
			gws[j] = gw
		}
		sort.Strings(gws)
		out[uids[i]] = gws
	}
	return firstErr
}
