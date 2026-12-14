package pubsub

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
)

type publishBatch struct{ sizes []int }

func (b *publishBatch) DialHook(next redis.DialHook) redis.DialHook          { return next }
func (b *publishBatch) ProcessHook(next redis.ProcessHook) redis.ProcessHook { return next }
func (b *publishBatch) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) > 0 && cmds[0].Name() == "publish" {
			b.sizes = append(b.sizes, len(cmds))
		}
		return next(ctx, cmds)
	}
}

func TestGroupPipelinePreservesTargets(t *testing.T) {
	rdb := testRedis(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	a, b := t.Name()+"A", t.Name()+"B"
	sub := rdb.Subscribe(ctx, Channel(a), Channel(b))
	defer sub.Close()
	for range 2 {
		if _, err := sub.Receive(ctx); err != nil {
			t.Fatal(err)
		}
	}
	hook := &publishBatch{}
	rdb.AddHook(hook)
	env := &imv1.Envelope{MsgId: "m", To: "g:room", Seq: 1}
	p := NewRedisPublisher(rdb)
	dest := map[string][]string{a: {"a", "c"}, b: {"b"}, t.Name() + "offline": {"d"}, t.Name() + "invalid": {"\xff"}}
	n, err := p.PublishGroup(ctx, dest, env)
	if n != 2 || err == nil || !slices.Equal(hook.sizes, []int{3}) {
		t.Fatalf("hits=%d err=%v batches=%v", n, err, hook.sizes)
	}
	expected := map[string][]string{Channel(a): dest[a], Channel(b): dest[b]}
	for range 2 {
		m, err := sub.ReceiveMessage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var push imv1.PushRequest
		want, found := expected[m.Channel]
		if err := proto.Unmarshal([]byte(m.Payload), &push); err != nil || !found || !proto.Equal(push.Envelope, env) || !slices.Equal(want, push.GroupUserIds) {
			t.Fatal("unexpected group payload", m.Channel, err)
		}
		delete(expected, m.Channel)
	}
	if n, err := p.PublishGroup(ctx, nil, env); n != 0 || err != nil || len(hook.sizes) != 1 {
		t.Fatal(n, err)
	}
}
