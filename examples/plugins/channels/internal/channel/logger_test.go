package channel

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

// TestLoggerDiscardsDebug proves the transport's debug level can never write a
// payload to a log: the level is discarded, not filtered by configuration.
func TestLoggerDiscardsDebug(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf)
	logger.Debug(context.Background(), "receive message, payload: ", `{"text":"secret question"}`)
	if buf.Len() != 0 {
		t.Fatalf("debug output must be discarded, got %q", buf.String())
	}
}

// TestLoggerWritesEveryOtherLevel proves the transport's own lines still reach the
// writer the plugin gave it, so an operator can see a connection failure.
func TestLoggerWritesEveryOtherLevel(t *testing.T) {
	var buf bytes.Buffer
	logger := NewLogger(&buf)
	ctx := context.Background()
	logger.Info(ctx, "connected")
	logger.Warn(ctx, "reconnecting")
	logger.Error(ctx, "failed")
	logger.Infof("recorded %d", 2)

	out := buf.String()
	for _, want := range []string{"info connected", "warn reconnecting", "error failed", "info recorded 2"} {
		if !strings.Contains(out, want) {
			t.Fatalf("logger output %q does not contain %q", out, want)
		}
	}
}

// TestLoggerWithoutWriterIsSafe proves a nil logger or writer is not a panic path:
// a plugin that failed to build its logger must still be able to run.
func TestLoggerWithoutWriterIsSafe(t *testing.T) {
	var nilLogger *Logger
	nilLogger.Infof("ignored")
	NewLogger(nil).Warnf("ignored")
}
