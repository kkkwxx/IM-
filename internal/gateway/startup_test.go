package gateway

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/redis/go-redis/v9"

	"im/internal/config"
)

func TestRunReturnsBindError(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()

	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	defer rdb.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := NewServer(config.Gateway{WSAddr: listener.Addr().String()}, nil, nil, nil, rdb)
	var opErr *net.OpError
	if err := s.Run(ctx); !errors.As(err, &opErr) || opErr.Op != "listen" {
		t.Errorf("expected listener bind failure, got %v", err)
	}
}
