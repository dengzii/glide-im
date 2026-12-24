package logger

import (
	"testing"

	"go.uber.org/zap/zapcore"
)

func TestSetLevel(t *testing.T) {
	original := logLevel.Level()
	t.Cleanup(func() {
		logLevel.SetLevel(original)
	})

	tests := []struct {
		configured string
		level      zapcore.Level
	}{
		{configured: "debug", level: zapcore.DebugLevel},
		{configured: "INFO", level: zapcore.InfoLevel},
		{configured: " warn ", level: zapcore.WarnLevel},
		{configured: "error", level: zapcore.ErrorLevel},
	}
	for _, test := range tests {
		if err := SetLevel(test.configured); err != nil {
			t.Fatalf("SetLevel(%q): %v", test.configured, err)
		}
		if got := logLevel.Level(); got != test.level {
			t.Fatalf("SetLevel(%q) = %s, want %s", test.configured, got, test.level)
		}
	}
}

func TestSetLevelRejectsInvalidValueWithoutChangingLevel(t *testing.T) {
	original := logLevel.Level()
	t.Cleanup(func() {
		logLevel.SetLevel(original)
	})
	if err := SetLevel("info"); err != nil {
		t.Fatal(err)
	}
	if err := SetLevel("verbose"); err == nil {
		t.Fatal("expected invalid level error")
	}
	if got := logLevel.Level(); got != zapcore.InfoLevel {
		t.Fatalf("level changed after invalid input: %s", got)
	}
}

func TestLevelFiltersLogOutput(t *testing.T) {
	original := logLevel.Level()
	t.Cleanup(func() {
		logLevel.SetLevel(original)
	})
	if err := SetLevel("warn"); err != nil {
		t.Fatal(err)
	}
	if Zap.Core().Enabled(zapcore.DebugLevel) || Zap.Core().Enabled(zapcore.InfoLevel) {
		t.Fatal("debug and info should be disabled at warn level")
	}
	if !Zap.Core().Enabled(zapcore.WarnLevel) || !Zap.Core().Enabled(zapcore.ErrorLevel) {
		t.Fatal("warn and error should be enabled at warn level")
	}
}
