package channel

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"
)

// Logger is the process log a channel App writes. It exists because a plugin
// process speaks its protocol on stdout: anything that logs to stdout by default
// corrupts the stream, so every channel hands its transport library this logger
// instead.
//
// The four context methods are the shape a transport library expects; the three
// *f methods are for the App's own lines. Debug is accepted and discarded rather
// than filtered: the payloads a transport logs at that level carry message bodies
// and credentials, which must never reach a log, so the level is not configurable.
type Logger struct {
	mu  sync.Mutex
	out io.Writer
	now func() time.Time
}

// NewLogger builds a logger that writes to out. In a plugin process out is
// os.Stderr; a test passes a buffer to assert what was recorded.
func NewLogger(out io.Writer) *Logger {
	return &Logger{out: out, now: time.Now}
}

// Debug is discarded, not filtered.
func (l *Logger) Debug(context.Context, ...interface{}) {}

// Info records one transport line.
func (l *Logger) Info(_ context.Context, args ...interface{}) { l.write("info", fmt.Sprint(args...)) }

// Warn records one transport warning.
func (l *Logger) Warn(_ context.Context, args ...interface{}) { l.write("warn", fmt.Sprint(args...)) }

// Error records one transport error.
func (l *Logger) Error(_ context.Context, args ...interface{}) { l.write("error", fmt.Sprint(args...)) }

// Infof records one of this App's own informational lines.
func (l *Logger) Infof(format string, args ...interface{}) {
	l.write("info", fmt.Sprintf(format, args...))
}

// Warnf records one of this App's own warnings.
func (l *Logger) Warnf(format string, args ...interface{}) {
	l.write("warn", fmt.Sprintf(format, args...))
}

// Errorf records one of this App's own errors.
func (l *Logger) Errorf(format string, args ...interface{}) {
	l.write("error", fmt.Sprintf(format, args...))
}

func (l *Logger) write(level, line string) {
	if l == nil || l.out == nil {
		return
	}
	line = strings.TrimSpace(line)
	if line == "" {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	fmt.Fprintf(l.out, "%s %s %s\n", l.now().UTC().Format(time.RFC3339), level, line)
}
