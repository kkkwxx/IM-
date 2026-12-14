package perf

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestTimerOptIn(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	defer slog.SetDefault(old)
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	var zero time.Time
	End(zero, "unused")
	if buf.Len() != 0 {
		t.Fatal("disabled trace emitted a record")
	}
	End(time.Now().Add(-time.Millisecond), "commit")
	if !strings.Contains(buf.String(), `"stage":"commit"`) || !strings.Contains(buf.String(), `"us":`) {
		t.Fatal(buf.String())
	}
}
