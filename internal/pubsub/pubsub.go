package pubsub

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
)

// Publisher 是推送通道抽象：M3 用 Redis Pub/Sub，将来换 Kafka 只换实现（锁定设计）。
// Pub/Sub 不保证送达——恰好匹配可靠性模型：推送只是通知，真相在库，客户端 SYNC 兜底。
type Publisher interface {
	Publish(ctx context.Context, gatewayAddr string, req *imv1.PushRequest) (int64, error)
	PublishGroup(ctx context.Context, targets map[string][]string, env *imv1.Envelope) (int64, error)
}

// Channel 每台 gateway 只订阅自己的专属频道，logic 查路由后定向发布，避免全局广播。
func Channel(gatewayAddr string) string { return "push:" + gatewayAddr }

type RedisPublisher struct {
	rdb *redis.Client
}

func NewRedisPublisher(rdb *redis.Client) *RedisPublisher {
	return &RedisPublisher{rdb: rdb}
}

func (p *RedisPublisher) Publish(ctx context.Context, gatewayAddr string, req *imv1.PushRequest) (int64, error) {
	data, err := proto.Marshal(req)
	if err != nil {
		return 0, err
	}
	return p.rdb.Publish(ctx, Channel(gatewayAddr), data).Result()
}

// PublishGroup 同一次往返发送各网关的独立指令。非事务，单个错误不抹掉其他订阅命中。
func (p *RedisPublisher) PublishGroup(ctx context.Context, targets map[string][]string, env *imv1.Envelope) (int64, error) {
	if len(targets) == 0 {
		return 0, nil
	}
	pipe := p.rdb.Pipeline()
	cmds := make(map[string]*redis.IntCmd, len(targets))
	var failures []error
	for gw, uids := range targets {
		data, err := proto.Marshal(&imv1.PushRequest{GroupUserIds: uids, Envelope: env})
		if err != nil {
			failures = append(failures, fmt.Errorf("encode %s: %w", gw, err))
			continue
		}
		cmds[gw] = pipe.Publish(ctx, Channel(gw), data)
	}
	// Exec 只返回首错。逐条处理，避免重发已经成功的通知。
	_, _ = pipe.Exec(ctx)
	var hits int64
	for gw, cmd := range cmds {
		n, err := cmd.Result()
		if err != nil {
			failures = append(failures, fmt.Errorf("publish %s: %w", gw, err))
			continue
		}
		hits += n
	}
	return hits, errors.Join(failures...)
}
