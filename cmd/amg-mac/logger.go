package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type LogLevel string

const (
	LevelInfo  LogLevel = "INFO"
	LevelWarn  LogLevel = "WARN"
	LevelError LogLevel = "ERROR"
)

// Logger writes lifecycle logs to stdout/stderr and a local file.
type Logger struct {
	mu      sync.Mutex
	logFile *os.File
}

// NewLogger opens <dir>/amg-mac.log for appending.
func NewLogger(dir string) (*Logger, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create log directory %q: %w", dir, err)
	}
	path := filepath.Join(dir, "amg-mac.log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open log file %q: %w", path, err)
	}
	l := &Logger{logFile: f}
	l.Infof("log opened path=%s", path)
	return l, nil
}

func (l *Logger) write(level LogLevel, msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	entry := fmt.Sprintf("[%s] [%s] %s\n", time.Now().Format(time.RFC3339), level, msg)
	_, _ = os.Stdout.WriteString(entry)
	if l.logFile != nil {
		_, _ = l.logFile.WriteString(entry)
	}
}

func (l *Logger) Infof(format string, args ...any)  { l.write(LevelInfo, fmt.Sprintf(format, args...)) }
func (l *Logger) Warnf(format string, args ...any)  { l.write(LevelWarn, fmt.Sprintf(format, args...)) }
func (l *Logger) Errorf(format string, args ...any) { l.write(LevelError, fmt.Sprintf(format, args...)) }

// Gateway logs a line emitted by the child process.
func (l *Logger) Gateway(line string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	entry := fmt.Sprintf("[%s] [GATEWAY] %s\n", time.Now().Format(time.RFC3339), line)
	_, _ = os.Stdout.WriteString(entry)
	if l.logFile != nil {
		_, _ = l.logFile.WriteString(entry)
	}
}

func (l *Logger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.logFile == nil {
		return nil
	}
	_ = l.logFile.Sync()
	err := l.logFile.Close()
	l.logFile = nil
	return err
}
