package server

import (
	"encoding/json"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// Logger is a tiny structured logger with level filtering and JSON output.
// It intentionally keeps the dependency surface stdlib-only. Level and format
// are atomic so a config reload can change them without recreating the logger.
type Logger struct {
	mu    sync.Mutex
	out   io.Writer
	level atomic.Int32
	json  atomic.Bool
}

const (
	levelDebug = iota
	levelInfo
	levelWarn
	levelError
)

func parseLevel(s string) int {
	switch s {
	case "debug":
		return levelDebug
	case "warn":
		return levelWarn
	case "error":
		return levelError
	default:
		return levelInfo
	}
}

// NewLogger builds a Logger writing to out.
func NewLogger(out io.Writer, level string, asJSON bool) *Logger {
	l := &Logger{out: out}
	l.level.Store(int32(parseLevel(level)))
	l.json.Store(asJSON)
	return l
}

// SetConfig updates level and output format atomically for reloads.
func (l *Logger) SetConfig(level string, asJSON bool) {
	if l == nil {
		return
	}
	l.level.Store(int32(parseLevel(level)))
	l.json.Store(asJSON)
}

// Debug logs a debug-level entry.
func (l *Logger) Debug(msg string, kv ...any) { l.log(levelDebug, msg, kv...) }

// Info logs an info-level entry.
func (l *Logger) Info(msg string, kv ...any) { l.log(levelInfo, msg, kv...) }

// Warn logs a warn-level entry.
func (l *Logger) Warn(msg string, kv ...any) { l.log(levelWarn, msg, kv...) }

// Error logs an error-level entry.
func (l *Logger) Error(msg string, kv ...any) { l.log(levelError, msg, kv...) }

func (l *Logger) log(lvl int, msg string, kv ...any) {
	if int32(lvl) < l.level.Load() {
		return
	}
	ts := time.Now().UTC().Format(time.RFC3339Nano)
	level := []string{"debug", "info", "warn", "error"}[lvl]

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.json.Load() {
		m := make(map[string]any, len(kv)/2+3)
		m["ts"] = ts
		m["level"] = level
		m["msg"] = msg
		for i := 0; i+1 < len(kv); i += 2 {
			if k, ok := kv[i].(string); ok {
				m[k] = kv[i+1]
			}
		}
		b, err := json.Marshal(m)
		if err == nil {
			l.out.Write(append(b, '\n'))
		}
		return
	}
	line := ts + " " + level + " " + msg
	for i := 0; i+1 < len(kv); i += 2 {
		line += " " + stringify(kv[i]) + "=" + stringify(kv[i+1])
	}
	l.out.Write([]byte(line + "\n"))
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case error:
		return t.Error()
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return ""
		}
		return string(b)
	}
}
