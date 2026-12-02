package logic

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"im/api/imv1"
	"im/internal/group"
	"im/internal/pubsub"
	"im/internal/route"
	"im/internal/seq"
	"im/internal/store"
)

type groupLoadSample struct {
	persistTime time.Duration
	commitTime  time.Time
	fanoutTime  time.Duration
	seq         uint64
	err         error
}

type groupLoadSampleKey struct{}

type groupLoadStore struct{ *store.Store }

func (s groupLoadStore) InsertMessage(ctx context.Context, m *store.Message) error {
	start := time.Now()
	err := s.Store.InsertMessage(ctx, m)
	sample := ctx.Value(groupLoadSampleKey{}).(*groupLoadSample)
	sample.commitTime = time.Now()
	sample.persistTime = sample.commitTime.Sub(start)
	return err
}

func TestGroupLoadDistribution(t *testing.T) {
	if os.Getenv("IM_TEST_GROUP_LOAD") != "1" {
		t.Skip("set IM_TEST_GROUP_LOAD=1 to run the group load comparison")
	}
	dsn, redisAddr := os.Getenv("IM_TEST_MYSQL_DSN"), os.Getenv("IM_TEST_REDIS_ADDR")
	if dsn == "" || redisAddr == "" {
		t.Fatal("group load comparison requires IM_TEST_MYSQL_DSN and IM_TEST_REDIS_ADDR")
	}
	ctx := context.Background()
	st, err := store.Open(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	routes := route.New(rdb, time.Minute)
	const workers, messages = 8, 96
	tag := fmt.Sprintf("load%x", time.Now().UnixNano())
	sub := rdb.Subscribe(ctx, pubsub.Channel(tag))
	defer sub.Close()
	if _, err := sub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	delivered := sub.Channel()
	go func() {
		for range delivered {
		}
	}()
	var members []string
	for i := range workers {
		uid := fmt.Sprintf("%s_%d", tag, i)
		if err := st.CreateUser(ctx, uid, "test fixture"); err != nil {
			t.Fatal(err)
		}
		defer st.DB().Exec(`DELETE FROM users WHERE username = ?`, uid)
		if err := routes.Register(ctx, uid, tag, tag); err != nil {
			t.Fatal(err)
		}
		defer routes.Remove(ctx, uid, tag)
		members = append(members, uid)
	}
	for _, tc := range []struct {
		name   string
		groups int
	}{{"one_group", 1}, {"eight_groups", workers}} {
		t.Run(tc.name, func(t *testing.T) {
			ids := make([]string, tc.groups)
			for i := range ids {
				id := fmt.Sprintf("%016x", time.Now().UnixNano())
				if err := st.CreateGroup(ctx, id, "load fixture", members[0], members[1:]); err != nil {
					t.Fatal(err)
				}
				ids[i] = "g:" + id
				t.Cleanup(func() {
					st.DB().Exec(`DELETE FROM group_members WHERE group_id = ?`, id)
					st.DB().Exec("DELETE FROM `groups` WHERE id = ?", id)
					st.DB().Exec(`DELETE FROM messages WHERE conv_id = ?`, "g:"+id)
					st.DB().Exec(`DELETE FROM message_seq_slots WHERE conv_id = ?`, "g:"+id)
					st.DB().Exec(`DELETE FROM message_sync_watermarks WHERE conv_id = ?`, "g:"+id)
					rdb.Del(ctx, "seq:g:"+id)
				})
			}
			probe := NewService(groupLoadStore{st}, seq.NewAllocator(rdb, st), routes, pubsub.NewRedisPublisher(rdb), group.NewService(st))
			workerCtx, cancelWorker := context.WithCancel(ctx)
			workerDone := make(chan error, 1)
			go func() {
				ticker := time.NewTicker(250 * time.Millisecond)
				defer ticker.Stop()
				for {
					select {
					case <-workerCtx.Done():
						workerDone <- nil
						return
					case <-ticker.C:
						for workerCtx.Err() == nil {
							more, err := st.SettleSequences(workerCtx, 5*time.Second)
							if err != nil && workerCtx.Err() == nil {
								workerDone <- err
								return
							}
							if !more {
								break
							}
						}
					}
				}
			}()
			defer func() {
				cancelWorker()
				if err := <-workerDone; err != nil {
					t.Errorf("settlement worker: %v", err)
				}
			}()

			start := make(chan struct{})
			var wg sync.WaitGroup
			var samples [messages]groupLoadSample
			for worker := range workers {
				wg.Go(func() {
					<-start
					for i := worker; i < messages; i += workers {
						sample := &samples[i]
						callCtx, cancel := context.WithTimeout(context.WithValue(ctx, groupLoadSampleKey{}, sample), 3*time.Second)
						res, err := probe.SendMessage(callCtx, &imv1.SendMessageRequest{Envelope: &imv1.Envelope{
							Type: imv1.MsgType_MSG_TYPE_TEXT, MsgId: fmt.Sprintf("%016x", i),
							From: members[worker], To: ids[worker%len(ids)], Content: "load probe",
						}})
						cancel()
						if err == nil && !res.GetDelivered() {
							err = fmt.Errorf("message %d did not reach the Redis publisher", i)
						}
						sample.err = err
						if err == nil {
							sample.seq = res.GetSeq()
							sample.fanoutTime = time.Since(sample.commitTime)
						}
					}
				})
			}
			started := time.Now()
			close(start)
			wg.Wait()
			elapsed := time.Since(started)
			var persist, fanout []time.Duration
			var lastCommit time.Time
			want := make(map[string]uint64, len(ids))
			for i, sample := range samples {
				if sample.err != nil {
					t.Fatalf("message %d: %v", i, sample.err)
				}
				if sample.commitTime.After(lastCommit) {
					lastCommit = sample.commitTime
				}
				id := ids[(i%workers)%len(ids)]
				want[id] = max(want[id], sample.seq)
				persist = append(persist, sample.persistTime)
				fanout = append(fanout, sample.fanoutTime)
			}
			slices.Sort(persist)
			slices.Sort(fanout)
			index95 := (messages*95+99)/100 - 1
			settleCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			for len(want) > 0 {
				for id, seq := range want {
					var watermark uint64
					err := st.DB().GetContext(settleCtx, &watermark, `SELECT COALESCE((SELECT settled_seq FROM message_sync_watermarks WHERE conv_id = ?), 0)`, id)
					if err != nil {
						t.Fatal(err)
					}
					if watermark >= seq {
						delete(want, id)
					}
				}
				if len(want) > 0 {
					select {
					case <-settleCtx.Done():
						t.Fatalf("watermarks did not catch up: %v", want)
					case <-time.After(20 * time.Millisecond):
					}
				}
			}
			t.Logf("messages=%d workers=%d throughput=%.0f msg/s persist_p95=%v fanout_p95=%v settle_tail=%v",
				messages, workers, float64(messages)/elapsed.Seconds(), persist[index95], fanout[index95], time.Since(lastCommit))
		})
	}
}
