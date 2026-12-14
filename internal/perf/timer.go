// Package perf provides opt-in local load-test timings without message or user data.
package perf

import (
	"log/slog"
	"os"
	"time"
)

var enabled = os.Getenv("IM_STAGE_TRACE") == "1"

func Start() time.Time {
	if enabled {
		return time.Now()
	}
	return time.Time{}
}

func End(start time.Time, stage string, fields ...any) {
	if !start.IsZero() {
		us := time.Since(start).Microseconds()
		slog.Info("timing", append(fields, "stage", stage, "us", us)...)
	}
}
