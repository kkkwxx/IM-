package store

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"
)

// 隔离策略同 store_test：每测试独占 username/uid，只清理自己的数据。
func testUserStore(t *testing.T) (*Store, string) {
	t.Helper()
	dsn := os.Getenv("IM_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("IM_TEST_MYSQL_DSN not set, skipping integration test")
	}
	s, err := Open(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	uid := "t_" + t.Name()
	clean := func() {
		s.db.Exec("DELETE FROM users WHERE username = ?", uid)
		s.db.Exec("DELETE FROM refresh_tokens WHERE uid = ?", uid)
	}
	clean()
	t.Cleanup(func() { clean(); s.Close() })
	return s, uid
}

func TestCreateUserDuplicate(t *testing.T) {
	s, uid := testUserStore(t)
	ctx := context.Background()

	if err := s.CreateUser(ctx, uid, "hash"); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateUser(ctx, uid, "hash"); err != ErrDuplicateUser {
		t.Fatalf("want ErrDuplicateUser, got %v", err)
	}
	u, err := s.GetUserByName(ctx, uid)
	if err != nil || u == nil || u.PasswordHash != "hash" {
		t.Fatalf("get: %+v err=%v", u, err)
	}
	if u, err := s.GetUserByName(ctx, uid+"_ghost"); err != nil || u != nil {
		t.Fatalf("ghost: want (nil,nil), got (%+v,%v)", u, err)
	}
}

func TestRefreshTokenRotation(t *testing.T) {
	s, uid := testUserStore(t)
	ctx := context.Background()

	if err := s.SaveRefreshToken(ctx, uid, "hash1", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	rotate := func(oldHash, newHash string) (bool, error) {
		return s.RotateRefreshToken(ctx, oldHash, time.Now().Add(time.Hour), func(owner string) (string, error) {
			if owner != uid {
				t.Fatalf("replacement owner = %q", owner)
			}
			return newHash, nil
		})
	}
	if ok, err := rotate("hash1", "hash2"); !ok || err != nil {
		t.Fatalf("rotation failed: ok=%v, err=%v", ok, err)
	}
	if ok, err := rotate("hash1", "hash3"); ok || err != nil {
		t.Fatalf("replay: ok=%v, err=%v", ok, err)
	}
	if ok, err := rotate("hash2", "hash4"); !ok || err != nil {
		t.Fatalf("replacement unusable: ok=%v, err=%v", ok, err)
	}
}

func TestRotationFailureAllowsRetry(t *testing.T) {
	s, uid := testUserStore(t)
	ctx := context.Background()
	exp := time.Now().Add(time.Hour)
	for _, hash := range []string{"old", "already-in-use"} {
		if err := s.SaveRefreshToken(ctx, uid, hash, exp); err != nil {
			t.Fatal(err)
		}
	}
	for _, prepare := range []func(string) (string, error){
		func(string) (string, error) { return "", errors.New("signing failed") },
		func(string) (string, error) { return "already-in-use", nil },
	} {
		if ok, err := s.RotateRefreshToken(ctx, "old", exp, prepare); ok || err == nil {
			t.Fatalf("expected failed rotation: ok=%v, err=%v", ok, err)
		}
	}
	ok, err := s.RotateRefreshToken(ctx, "old", exp, func(string) (string, error) { return "retry", nil })
	if !ok || err != nil {
		t.Fatalf("retry failed: ok=%v, err=%v", ok, err)
	}
}

func TestRefreshTokenExpired(t *testing.T) {
	s, uid := testUserStore(t)
	ctx := context.Background()

	if err := s.SaveRefreshToken(ctx, uid, "hash-exp", time.Now().Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	ok, err := s.RotateRefreshToken(ctx, "hash-exp", time.Now().Add(time.Hour), func(string) (string, error) {
		t.Fatal("issued replacement for expired token")
		return "", nil
	})
	if ok || err != nil {
		t.Fatalf("expired: ok=%v, err=%v", ok, err)
	}
}

// 并发重放：8 个请求同时消费同一 token，事务行锁保证只有一个成功。
func TestConcurrentRefreshReplay(t *testing.T) {
	s, uid := testUserStore(t)
	ctx := context.Background()

	if err := s.SaveRefreshToken(ctx, uid, "hash-race", time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := s.RotateRefreshToken(ctx, "hash-race", time.Now().Add(time.Hour), func(string) (string, error) {
				return "race-winner", nil
			})
			if err != nil {
				t.Errorf("consume: %v", err)
				return
			}
			if ok {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("exactly one consume must win, got %d", wins)
	}
}
