package main

import (
	"context"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/redis/go-redis/v9"

	"im/internal/auth"
	"im/internal/config"
	"im/internal/group"
	"im/internal/logic"
	"im/internal/pubsub"
	"im/internal/route"
	"im/internal/seq"
	"im/internal/store"
)

func main() {
	cfgPath := flag.String("config", "configs/config.json", "config file path")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		slog.Error("load config", "err", err)
		os.Exit(1)
	}

	st, err := store.Open(context.Background(), cfg.Logic.MySQLDSN)
	if err != nil {
		slog.Error("open mysql", "err", err)
		os.Exit(1)
	}
	defer st.Close()
	if err := st.CheckConversationSchema(context.Background()); err != nil {
		slog.Error("check MySQL schema", "err", err)
		os.Exit(1)
	}

	rdb := redis.NewClient(&redis.Options{Addr: cfg.Logic.RedisAddr})
	defer rdb.Close()
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		slog.Error("ping redis", "err", err)
		os.Exit(1)
	}
	alloc := seq.NewAllocator(rdb, st)
	routes := route.New(rdb, route.DefaultTTL)
	pub := pubsub.NewRedisPublisher(rdb)

	lis, err := net.Listen("tcp", cfg.Logic.GRPCAddr)
	if err != nil {
		slog.Error("listen", "err", err)
		os.Exit(1)
	}
	grpcSrv := grpc.NewServer()
	groupSvc := group.NewService(st)
	logic.Register(grpcSrv, st, alloc, routes, pub, groupSvc)

	// HTTP：/ 走 auth（register/login/refresh），/groups 与 /groups/ 走群管理。
	// 群路由自带 /groups 前缀，直接挂载，不做 StripPrefix。
	rootMux := http.NewServeMux()
	rootMux.HandleFunc("GET /conversations", logic.DirectConversations(st, []byte(cfg.JWTSecret)))
	groupMux := group.NewHandlers(groupSvc, []byte(cfg.JWTSecret)).Routes()
	rootMux.Handle("/groups", groupMux)
	rootMux.Handle("/groups/", groupMux)
	rootMux.Handle("/", auth.NewHandlers(st, []byte(cfg.JWTSecret)).Routes())
	httpSrv := &http.Server{
		Addr:    cfg.Logic.HTTPAddr,
		Handler: rootMux,
	}
	go func() {
		slog.Info("http started", "addr", cfg.Logic.HTTPAddr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("http serve", "err", err)
			os.Exit(1)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	settlementDone := make(chan struct{})
	go func() {
		defer close(settlementDone)
		runSeqSettlement(ctx, st)
	}()
	defer func() {
		stop()
		<-settlementDone
	}()
	go func() {
		<-ctx.Done()
		grpcSrv.GracefulStop()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		httpSrv.Shutdown(shutdownCtx)
	}()

	slog.Info("logic started", "grpc", cfg.Logic.GRPCAddr)
	if err := grpcSrv.Serve(lis); err != nil {
		slog.Error("logic serve", "err", err)
		os.Exit(1)
	}
}

func runSeqSettlement(ctx context.Context, st *store.Store) {
	const gapGrace = 5 * time.Second
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for ctx.Err() == nil {
		more, err := st.SettleSequences(ctx, gapGrace)
		if err != nil && ctx.Err() == nil {
			slog.Error("sequence settlement", "err", err)
		}
		if more && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
