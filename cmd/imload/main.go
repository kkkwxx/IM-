// imload measures an isolated IM deployment over its real WebSocket protocol.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"im/internal/config"
	"im/internal/group"
	"im/internal/store"
)

type options struct {
	groupRates                        string
	groupSenders                      int
	path, plans, idle, direct, groups string
	connections, repeats              int
	warmup, window, drain             time.Duration
}

type lab struct {
	ctx       context.Context
	cfg       config.Config
	addresses [2]string
	ids       [2]string
	st        *store.Store
	rdb       *redis.Client
	run       string
	output    *json.Encoder
	opts      options
}

func main() {
	var opts options
	var second, secondID string
	flag.StringVar(&opts.path, "config", "", "isolated deployment config (including Gateway A)")
	flag.StringVar(&second, "gateway-b", "", "address of Gateway B")
	flag.StringVar(&secondID, "gateway-b-id", "", "route ID of Gateway B")
	flag.StringVar(&opts.plans, "plan", "idle,direct,group", "comma-separated plans")
	flag.StringVar(&opts.idle, "idle", "500,1000,2000,5000", "single-Gateway idle connection steps")
	flag.StringVar(&opts.direct, "direct", "5,10,20,30,50", "direct messages per second")
	flag.StringVar(&opts.groups, "groups", "8,50,100,500", "online group member steps")
	flag.StringVar(&opts.groupRates, "group-rates", "1", "total messages per second for each group size")
	flag.IntVar(&opts.groupSenders, "group-senders", 1, "round-robin group senders, Gateway A first")
	flag.IntVar(&opts.connections, "connections", 500, "total connections for the dual-Gateway run (even)")
	flag.IntVar(&opts.repeats, "peak-repeats", 3, "total runs at the last direct/group step")
	flag.DurationVar(&opts.warmup, "warmup", time.Minute, "warmup for each step")
	flag.DurationVar(&opts.window, "window", 5*time.Minute, "measurement window")
	flag.DurationVar(&opts.drain, "drain", 5*time.Second, "maximum realtime receive window per message")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, opts, second, secondID); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, opts options, second, secondID string) error {
	if opts.path == "" || opts.connections < 2 || opts.connections%2 != 0 || opts.repeats < 1 ||
		opts.window <= 0 || opts.warmup < 0 || opts.drain <= 0 {
		return fmt.Errorf("set isolated config, even connections, positive window/drain/repeats")
	}
	plans := strings.Split(opts.plans, ",")
	for _, plan := range plans {
		switch plan {
		case "idle", "direct", "group":
		default:
			return fmt.Errorf("unknown plan %q", plan)
		}
	}
	cfg, err := config.Load(opts.path)
	if err != nil {
		return fmt.Errorf("load lab config: %w", err)
	}
	st, err := store.Open(ctx, cfg.Logic.MySQLDSN)
	if err != nil {
		return fmt.Errorf("connect to isolated MySQL: %T", err)
	}
	defer st.Close()
	rdb := redis.NewClient(&redis.Options{Addr: cfg.Logic.RedisAddr})
	defer rdb.Close()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("connect to isolated Redis: %T", err)
	}
	l := &lab{ctx: ctx, cfg: *cfg, st: st, rdb: rdb, opts: opts, run: rand.Text()[:12],
		addresses: [2]string{cfg.Gateway.WSAddr, second}, ids: [2]string{cfg.Gateway.Addr, secondID},
		output: json.NewEncoder(os.Stdout)}
	dual := false
	for _, plan := range plans {
		if plan == "idle" {
			if err := l.runIdle(); err != nil {
				return err
			}
		} else {
			dual = true
		}
	}
	if !dual {
		return nil
	}
	if second == "" || secondID == "" || second == l.addresses[0] || secondID == l.ids[0] {
		return fmt.Errorf("dual plan requires a distinct Gateway B address and route ID")
	}
	names, err := l.seedUsers(opts.connections, "user")
	if err != nil {
		return err
	}
	pool := newPool(l, names, true)
	defer pool.close()
	if err := pool.connectAll(); err != nil {
		return err
	}
	if err := l.checkRoundTrip(pool); err != nil {
		return err
	}
	for _, plan := range plans {
		var steps []int
		switch plan {
		case "idle":
			continue
		case "direct":
			steps, err = parseSteps(opts.direct, 1, 1000)
		case "group":
			steps, err = parseSteps(opts.groups, 2, min(500, len(names)))
		}
		if err != nil {
			return err
		}
		for stepIndex, step := range steps {
			scenarios := []scenario{{kind: plan, rate: step, members: 2}}
			if plan == "group" {
				g, err := group.NewService(st).Create(ctx, names[0], "load "+strconv.Itoa(step), names[1:step])
				if err != nil {
					return fmt.Errorf("seed group of %d: %w", step, err)
				}
				scenarios, err = groupScenarios(g.ID, step, opts.groupRates, opts.groupSenders)
				if err != nil {
					return err
				}
			}
			for i, sc := range scenarios {
				count := 1
				if stepIndex == len(steps)-1 && i == len(scenarios)-1 {
					count = opts.repeats
				}
				for round := 1; round <= count; round++ {
					halt, err := l.runTrial(pool, sc, round)
					if err != nil {
						return err
					}
					if halt {
						return fmt.Errorf("stopped ascending after %s step %d rate %d, inspect the JSONL result", plan, step, sc.rate)
					}
				}
			}
		}
	}
	return nil
}

func parseSteps(list string, lower, upper int) ([]int, error) {
	steps := make([]int, 0, 5)
	for _, item := range strings.Split(list, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(item))
		if err != nil || n < lower || n > upper || (len(steps) > 0 && n <= steps[len(steps)-1]) {
			return nil, fmt.Errorf("steps must be strictly increasing integers between %d and %d", lower, upper)
		}
		steps = append(steps, n)
	}
	return steps, nil
}

func (l *lab) seedUsers(n int, prefix string) ([]string, error) {
	names := make([]string, n)
	for i := 0; i < n; i += 250 {
		var values []string
		var args []any
		for j := i; j < min(i+250, n); j++ {
			names[j] = fmt.Sprintf("%s_%s_%d", prefix, l.run, j)
			values = append(values, "(?, 'load-fixture', CURRENT_TIMESTAMP(3))")
			args = append(args, names[j])
		}
		if _, err := l.st.DB().ExecContext(l.ctx, "INSERT INTO users (username,password_hash,created_at) VALUES "+
			strings.Join(values, ","), args...); err != nil {
			return nil, fmt.Errorf("seed load users: %w", err)
		}
	}
	return names, nil
}

func messagePrefix() string {
	var id [4]byte
	_, _ = rand.Read(id[:])
	return hex.EncodeToString(id[:])
}

func sleepUntil(ctx context.Context, deadline time.Time) error {
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
