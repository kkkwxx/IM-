package route

import (
	"context"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

type routeBatches struct {
	sizes, keys []int
	missFirst   bool
}

func (b *routeBatches) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (b *routeBatches) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (b *routeBatches) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) > 0 && cmds[0].Name() == "evalsha" {
			// 只让指定命令命中 NOSCRIPT，避免清空共享 Redis 的脚本缓存。
			if b.missFirst && len(b.sizes) == 0 {
				cmds[0].Args()[1] = strings.Repeat("0", 40)
			}
			b.sizes = append(b.sizes, len(cmds))
			for _, cmd := range cmds {
				b.keys = append(b.keys, cmd.Args()[2].(int))
			}
		}
		return next(ctx, cmds)
	}
}

func TestLookupManyColdScript(t *testing.T) {
	tb, rdb, uid := testTable(t)
	ctx := context.Background()
	if err := tb.Register(ctx, uid, "live", "gw"); err != nil {
		t.Fatal(err)
	}
	rdb.AddHook(&routeBatches{missFirst: true})
	got, err := tb.LookupMany(ctx, []string{uid, uid + "offline"})
	if err != nil || !slices.Equal(got[uid], []string{"gw"}) || len(got[uid+"offline"]) != 0 {
		t.Fatalf("cold script routes=%v error=%v", got, err)
	}
}

// 错误键不能使其他成员漏收，离线空结果不能让后一位成员的路由错位。
func TestLookupManyBoundedPartialResults(t *testing.T) {
	tb, rdb, uid := testTable(t)
	ctx := context.Background()
	uids := make([]string, 257)
	for i := range uids {
		uids[i] = uid + strconv.Itoa(i)
	}
	t.Cleanup(func() { rdb.Del(ctx, key(uids[0]), key(uids[1]), key(uids[256])) })
	for i, gw := range []string{"b", "a", "b"} {
		if err := tb.Register(ctx, uids[0], strconv.Itoa(i), gw); err != nil {
			t.Fatal(err)
		}
	}
	if err := rdb.HSet(ctx, key(uids[0]), "dead", "stale|1").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rdb.Set(ctx, key(uids[1]), "wrong type", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	if err := tb.Register(ctx, uids[256], "live", "c"); err != nil {
		t.Fatal(err)
	}
	hook := &routeBatches{}
	rdb.AddHook(hook)
	got, err := tb.LookupMany(ctx, uids)
	if err == nil || !slices.Equal(got[uids[0]], []string{"a", "b"}) || len(got[uids[1]]) != 0 ||
		len(got[uids[255]]) != 0 || !slices.Equal(got[uids[256]], []string{"c"}) {
		t.Fatalf("routes=%v error=%v", got, err)
	}
	if n, err := rdb.HLen(ctx, key(uids[0])).Result(); err != nil || n != 3 {
		t.Fatalf("stale field retained: %d, %v", n, err)
	}
	if !slices.Equal(hook.sizes, []int{3}) || !slices.Equal(hook.keys, []int{128, 128, 1}) {
		t.Fatalf("unbounded or serial lookup: %v", hook.sizes)
	}
}

// 集成测试需要真实 Redis：
// IM_TEST_REDIS_ADDR=127.0.0.1:6379 go test ./internal/route/
//
// 隔离策略：每个测试独占 uid（route:rt_<TestName>），只清理自己的键，不做 FlushDB。
func testTable(t *testing.T) (*Table, *redis.Client, string) {
	t.Helper()
	addr := os.Getenv("IM_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("IM_TEST_REDIS_ADDR not set, skipping integration test")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	uid := "rt_" + t.Name()
	clean := func() { rdb.Del(context.Background(), key(uid)) }
	clean()
	t.Cleanup(func() { clean(); rdb.Close() })
	return New(rdb, DefaultTTL), rdb, uid
}

func lookupJoined(t *testing.T, tb *Table, uid string) string {
	t.Helper()
	gws, err := tb.Lookup(context.Background(), uid)
	if err != nil {
		t.Fatal(err)
	}
	return strings.Join(gws, ",")
}

func TestRegisterLookup(t *testing.T) {
	tb, _, uid := testTable(t)
	ctx := context.Background()

	if got := lookupJoined(t, tb, uid); got != "" {
		t.Fatalf("unknown uid should have no routes, got %q", got)
	}
	if err := tb.Register(ctx, uid, "c1", "gw-1"); err != nil {
		t.Fatal(err)
	}
	if got := lookupJoined(t, tb, uid); got != "gw-1" {
		t.Fatalf("got %q, want gw-1", got)
	}
}

func TestMultiDeviceDedupAndSort(t *testing.T) {
	tb, _, uid := testTable(t)
	ctx := context.Background()

	// 三台设备分布在两台 gateway：同 gw 去重，结果排序稳定
	for _, r := range []struct{ conn, gw string }{{"c1", "gw-2"}, {"c2", "gw-1"}, {"c3", "gw-2"}} {
		if err := tb.Register(ctx, uid, r.conn, r.gw); err != nil {
			t.Fatal(err)
		}
	}
	if got := lookupJoined(t, tb, uid); got != "gw-1,gw-2" {
		t.Fatalf("got %q, want gw-1,gw-2", got)
	}
}

func TestRemoveOnlyOwnField(t *testing.T) {
	tb, _, uid := testTable(t)
	ctx := context.Background()

	if err := tb.Register(ctx, uid, "c1", "gw-1"); err != nil {
		t.Fatal(err)
	}
	if err := tb.Register(ctx, uid, "c2", "gw-2"); err != nil {
		t.Fatal(err)
	}
	// c1 断开只删自己的 field，c2（另一台设备/另一台 gateway）不受影响
	if err := tb.Remove(ctx, uid, "c1"); err != nil {
		t.Fatal(err)
	}
	if got := lookupJoined(t, tb, uid); got != "gw-2" {
		t.Fatalf("after c1 removal got %q, want gw-2", got)
	}
	if err := tb.Remove(ctx, uid, "c2"); err != nil {
		t.Fatal(err)
	}
	if got := lookupJoined(t, tb, uid); got != "" {
		t.Fatalf("after all removals got %q, want empty", got)
	}
}

// 查询清理已过期或格式损坏的 field，并保留活跃设备。
func TestStaleAndMalformedFieldsFiltered(t *testing.T) {
	tb, rdb, uid := testTable(t)
	ctx := context.Background()

	if err := tb.Register(ctx, uid, "alive", "gw-1"); err != nil {
		t.Fatal(err)
	}
	stale := time.Now().Add(-DefaultTTL - time.Second).UnixMilli()
	if err := rdb.HSet(ctx, key(uid),
		"dead", "gw-dead|"+strconv.FormatInt(stale, 10),
		"garbage", "no-timestamp-separator",
		"badts", "gw-bad|not-a-number",
	).Err(); err != nil {
		t.Fatal(err)
	}
	if got := lookupJoined(t, tb, uid); got != "gw-1" {
		t.Fatalf("stale/malformed fields must be filtered, got %q", got)
	}
	if n, err := rdb.HLen(ctx, key(uid)).Result(); n != 1 || err != nil {
		t.Fatalf("expected only the live field to remain, got %d, err=%v", n, err)
	}
}

func TestRenewRefreshesTimestampAndTTL(t *testing.T) {
	tb, rdb, uid := testTable(t)
	ctx := context.Background()

	if err := tb.Register(ctx, uid, "c1", "gw-1"); err != nil {
		t.Fatal(err)
	}
	tsOf := func() int64 {
		val, err := rdb.HGet(ctx, key(uid), "c1").Result()
		if err != nil {
			t.Fatal(err)
		}
		i := strings.LastIndex(val, "|")
		ts, err := strconv.ParseInt(val[i+1:], 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return ts
	}
	first := tsOf()
	time.Sleep(5 * time.Millisecond)
	if err := tb.Renew(ctx, uid, "c1", "gw-1"); err != nil {
		t.Fatal(err)
	}
	if second := tsOf(); second <= first {
		t.Fatalf("renew must refresh timestamp: first=%d second=%d", first, second)
	}
	ttl, err := rdb.TTL(ctx, key(uid)).Result()
	if err != nil {
		t.Fatal(err)
	}
	if ttl <= 0 || ttl > DefaultTTL {
		t.Fatalf("key TTL must be in (0, %v], got %v", DefaultTTL, ttl)
	}
}

func TestRenewPrunesStaleFieldsWithoutLookup(t *testing.T) {
	tb, rdb, uid := testTable(t)
	ctx := context.Background()
	if err := tb.Register(ctx, uid, "live", "gw-live"); err != nil {
		t.Fatal(err)
	}
	if err := rdb.HSet(ctx, key(uid), "dead", "gw-dead|1", "renewing", "gw-old|1").Err(); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, id := range []string{"live", "renewing"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := tb.Renew(ctx, uid, id, "gw-live"); err != nil {
				t.Errorf("renew %s: %v", id, err)
			}
		}()
	}
	wg.Wait()
	fields, err := rdb.HGetAll(ctx, key(uid)).Result()
	if err != nil || len(fields) != 2 || fields["live"] == "" || fields["renewing"] == "" {
		t.Fatalf("expected only both renewed fields, got %v, err=%v", fields, err)
	}
}

// 并发登记/续期/删除各自 field：connID 唯一使互不干扰，最终全部清空。
func TestConcurrentRegisterRenewRemove(t *testing.T) {
	tb, _, uid := testTable(t)
	ctx := context.Background()

	const n = 16
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			connID := "c" + strconv.Itoa(i)
			gw := "gw-" + strconv.Itoa(i%3)
			if err := tb.Register(ctx, uid, connID, gw); err != nil {
				t.Errorf("register %s: %v", connID, err)
				return
			}
			if err := tb.Renew(ctx, uid, connID, gw); err != nil {
				t.Errorf("renew %s: %v", connID, err)
			}
			if err := tb.Remove(ctx, uid, connID); err != nil {
				t.Errorf("remove %s: %v", connID, err)
			}
		}(i)
	}
	wg.Wait()
	if got := lookupJoined(t, tb, uid); got != "" {
		t.Fatalf("all fields removed, got %q", got)
	}
}

func TestPresenceEdgesAndOnline(t *testing.T) {
	tb, rdb, uid := testTable(t)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	sub := rdb.Subscribe(ctx, PresenceChannel)
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{tb.Register(ctx, uid, "one", "a"), tb.Renew(ctx, uid, "one", "a"), tb.Register(ctx, uid, "two", "b"), tb.Remove(ctx, uid, "one")} {
		if err != nil {
			t.Fatal(err)
		}
	}
	states, err := tb.Online(ctx, []string{uid, uid + "offline"})
	if err != nil || !states[uid] || states[uid+"offline"] {
		t.Fatal(states, err)
	}
	if err := tb.Remove(ctx, uid, "two"); err != nil {
		t.Fatal(err)
	}
	if err := tb.Remove(ctx, uid, "two"); err != nil {
		t.Fatal(err)
	}
	states, err = tb.Online(ctx, []string{uid})
	if err != nil || states[uid] {
		t.Fatal(states, err)
	}
	if err := rdb.Publish(ctx, PresenceChannel, uid+"done").Err(); err != nil {
		t.Fatal(err)
	}
	count := 0
	for {
		msg, err := sub.ReceiveMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if msg.Payload == uid+"done" {
			break
		}
		if msg.Payload == uid {
			count++
		}
	}
	if count != 2 {
		t.Fatalf("want two transitions, got %d", count)
	}
}
