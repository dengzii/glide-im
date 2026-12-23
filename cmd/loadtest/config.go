package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"time"
)

type config struct {
	URL                string
	SecretKey          string
	Users              int
	UIDBase            int64
	Rate               float64
	Duration           time.Duration
	ConnectRamp        time.Duration
	ConnectConcurrency int
	DialTimeout        time.Duration
	AckTimeout         time.Duration
	DrainTimeout       time.Duration
	MessageSize        int
	AutoAck            bool
	ReportInterval     time.Duration
	Output             string
	MaxErrorSamples    int
}

type publicConfig struct {
	URL                string        `json:"url"`
	Users              int           `json:"users"`
	UIDBase            int64         `json:"uid_base"`
	RatePerClient      float64       `json:"rate_per_client"`
	Duration           time.Duration `json:"duration_ns"`
	ConnectRamp        time.Duration `json:"connect_ramp_ns"`
	ConnectConcurrency int           `json:"connect_concurrency"`
	MessageSize        int           `json:"message_size"`
	AutoAck            bool          `json:"auto_ack"`
}

func (c config) public() publicConfig {
	return publicConfig{
		URL:                c.URL,
		Users:              c.Users,
		UIDBase:            c.UIDBase,
		RatePerClient:      c.Rate,
		Duration:           c.Duration,
		ConnectRamp:        c.ConnectRamp,
		ConnectConcurrency: c.ConnectConcurrency,
		MessageSize:        c.MessageSize,
		AutoAck:            c.AutoAck,
	}
}

func parseConfig(args []string) (config, error) {
	var c config
	flags := flag.NewFlagSet("loadtest", flag.ContinueOnError)
	flags.StringVar(&c.URL, "url", "ws://192.168.0.45:8083/ws", "Glide WebSocket URL")
	flags.StringVar(&c.SecretKey, "secret-key", os.Getenv("GLIDE_SECRET_KEY"), "credential SecretKey (prefer GLIDE_SECRET_KEY)")
	flags.IntVar(&c.Users, "users", 2, "total users; must be even and users are paired by index")
	flags.Int64Var(&c.UIDBase, "uid-base", 900000, "first numeric test UID")
	flags.Float64Var(&c.Rate, "rate", 1, "message attempts per second per client; 0 means idle connections")
	flags.DurationVar(&c.Duration, "duration", 30*time.Second, "message sending duration")
	flags.DurationVar(&c.ConnectRamp, "connect-ramp", 2*time.Second, "time over which connections are started")
	flags.IntVar(&c.ConnectConcurrency, "connect-concurrency", 20, "maximum concurrent connection/authentication attempts")
	flags.DurationVar(&c.DialTimeout, "dial-timeout", 10*time.Second, "WebSocket connect and authentication timeout")
	flags.DurationVar(&c.AckTimeout, "ack-timeout", 10*time.Second, "server ACK timeout for each message")
	flags.DurationVar(&c.DrainTimeout, "drain-timeout", 10*time.Second, "time to wait for deliveries after sending stops")
	flags.IntVar(&c.MessageSize, "message-size", 64, "message content size in bytes")
	flags.BoolVar(&c.AutoAck, "auto-ack", true, "send ack.request after receiving and validating a chat message")
	flags.DurationVar(&c.ReportInterval, "report-interval", 5*time.Second, "progress output interval; 0 disables progress output")
	flags.StringVar(&c.Output, "output", "", "optional JSON report path")
	flags.IntVar(&c.MaxErrorSamples, "max-error-samples", 10, "maximum error samples retained in memory")
	if err := flags.Parse(args); err != nil {
		return config{}, err
	}
	if err := c.validate(); err != nil {
		return config{}, err
	}
	return c, nil
}

func (c config) validate() error {
	if c.URL == "" {
		return errors.New("url is required")
	}
	if c.SecretKey == "" {
		return errors.New("secret key is required; set GLIDE_SECRET_KEY or -secret-key")
	}
	if c.Users < 2 || c.Users%2 != 0 {
		return errors.New("users must be an even number >= 2")
	}
	if c.UIDBase < 0 {
		return errors.New("uid-base must be non-negative")
	}
	if c.Rate < 0 || c.Rate > 1_000_000 {
		return errors.New("rate must be between 0 and 1000000")
	}
	if c.Duration <= 0 || c.DialTimeout <= 0 || c.AckTimeout <= 0 || c.DrainTimeout < 0 {
		return errors.New("invalid duration or timeout")
	}
	if c.ConnectRamp < 0 || c.ConnectConcurrency <= 0 {
		return errors.New("invalid connection ramp or concurrency")
	}
	if c.MessageSize <= 0 {
		return errors.New("message-size must be > 0")
	}
	if c.ReportInterval < 0 || c.MaxErrorSamples < 0 {
		return errors.New("report interval and error samples must be >= 0")
	}
	if int64(c.Users) > (1<<63-1)-c.UIDBase {
		return fmt.Errorf("uid range overflows int64")
	}
	return nil
}
