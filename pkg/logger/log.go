package logger

import (
	"fmt"
	"strings"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

var Zap *zap.Logger

var sugar *zap.SugaredLogger
var logLevel = zap.NewAtomicLevelAt(zapcore.InfoLevel)

func init() {
	config := zap.NewDevelopmentConfig()
	config.Level = logLevel
	var err error
	Zap, err = config.Build(
		zap.Development(),
		zap.AddCallerSkip(1),
		zap.WithCaller(true),
		zap.AddCaller(),
	)
	if err != nil {
		panic(err)
	}
	sugar = Zap.Sugar()
}

// SetLevel changes the process-wide minimum log level. It is safe to call while
// the logger is in use, although glide-server normally calls it once at startup.
func SetLevel(level string) error {
	normalized := strings.ToLower(strings.TrimSpace(level))
	switch normalized {
	case "debug", "info", "warn", "error":
		return logLevel.UnmarshalText([]byte(normalized))
	default:
		return fmt.Errorf("unsupported log level %q; expected debug, info, warn or error", level)
	}
}

func E(format string, logs ...interface{}) {
	sugar.Errorf(format, logs...)
}

func I(format string, args ...interface{}) {
	sugar.Infof(format, args...)
}

func D(format string, args ...interface{}) {
	sugar.Debugf(format, args...)
}

// IsDebug reports whether debug logging is enabled. Guard hot-path D calls with
// it: even though zap discards the message below the configured level, the
// variadic argument slice is still allocated at the call site.
func IsDebug() bool {
	return logLevel.Level() <= zapcore.DebugLevel
}

func W(format string, args ...interface{}) {
	sugar.Warnf(format, args)
}

func ErrE(msg string, e error) {
	Zap.Error(msg, zap.Error(e))
}

func ErrStr(msg string, k string, v string) {
	Zap.Error(msg, zap.String(k, v))
}

func ErrInt(msg string, k string, v int64) {
	Zap.Error(msg, zap.Int64(k, v))
}

func DebugStr(msg string, k string, v string) {
	Zap.Debug(msg, zap.String(k, v))
}
