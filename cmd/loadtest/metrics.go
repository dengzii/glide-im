package main

import (
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var latencyBuckets = []time.Duration{
	time.Millisecond,
	2 * time.Millisecond,
	5 * time.Millisecond,
	10 * time.Millisecond,
	20 * time.Millisecond,
	50 * time.Millisecond,
	100 * time.Millisecond,
	200 * time.Millisecond,
	500 * time.Millisecond,
	time.Second,
	2 * time.Second,
	5 * time.Second,
	10 * time.Second,
	30 * time.Second,
}

type latencyHistogram struct {
	mu       sync.Mutex
	counts   []uint64
	count    uint64
	sum      time.Duration
	max      time.Duration
	overflow uint64
}

func newLatencyHistogram() *latencyHistogram {
	return &latencyHistogram{counts: make([]uint64, len(latencyBuckets))}
}

func (h *latencyHistogram) observe(value time.Duration) {
	if value < 0 {
		value = 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.count++
	h.sum += value
	if value > h.max {
		h.max = value
	}
	for index, upper := range latencyBuckets {
		if value <= upper {
			h.counts[index]++
			return
		}
	}
	h.overflow++
}

type latencyReport struct {
	Count  uint64  `json:"count"`
	MeanMS float64 `json:"mean_ms"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
}

func (h *latencyHistogram) snapshot() latencyReport {
	h.mu.Lock()
	defer h.mu.Unlock()
	report := latencyReport{
		Count: h.count,
		MaxMS: durationMS(h.max),
	}
	if h.count == 0 {
		return report
	}
	report.MeanMS = durationMS(h.sum) / float64(h.count)
	report.P50MS = h.percentileLocked(50)
	report.P95MS = h.percentileLocked(95)
	report.P99MS = h.percentileLocked(99)
	return report
}

func (h *latencyHistogram) percentileLocked(percentile uint64) float64 {
	target := (h.count*percentile + 99) / 100
	var cumulative uint64
	for index, count := range h.counts {
		cumulative += count
		if cumulative >= target {
			return durationMS(latencyBuckets[index])
		}
	}
	return durationMS(h.max)
}

func durationMS(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

type counters struct {
	ConnectAttempts    uint64
	ConnectSuccess     uint64
	ConnectErrors      uint64
	CurrentConnections int64
	SendAttempts       uint64
	SendSuccess        uint64
	SendCanceled       uint64
	SendErrors         uint64
	AckTimeouts        uint64
	ServerAcks         uint64
	Received           uint64
	DuplicateMessages  uint64
	UnexpectedMessages uint64
	ContentErrors      uint64
	Delivered          uint64
	AutoAcks           uint64
	AutoAckErrors      uint64
	ProtocolErrors     uint64
	UnexpectedAcks     uint64
	DuplicateMIDs      uint64
	Outstanding        int64
}

type counterSnapshot struct {
	ConnectAttempts    uint64 `json:"connect_attempts"`
	ConnectSuccess     uint64 `json:"connect_success"`
	ConnectErrors      uint64 `json:"connect_errors"`
	CurrentConnections int64  `json:"current_connections"`
	SendAttempts       uint64 `json:"send_attempts"`
	SendSuccess        uint64 `json:"send_success"`
	SendCanceled       uint64 `json:"send_canceled"`
	SendErrors         uint64 `json:"send_errors"`
	AckTimeouts        uint64 `json:"ack_timeouts"`
	ServerAcks         uint64 `json:"server_acks"`
	Received           uint64 `json:"received"`
	DuplicateMessages  uint64 `json:"duplicate_messages"`
	UnexpectedMessages uint64 `json:"unexpected_messages"`
	ContentErrors      uint64 `json:"content_errors"`
	Delivered          uint64 `json:"delivered"`
	AutoAcks           uint64 `json:"auto_acks"`
	AutoAckErrors      uint64 `json:"auto_ack_errors"`
	ProtocolErrors     uint64 `json:"protocol_errors"`
	UnexpectedAcks     uint64 `json:"unexpected_acks"`
	DuplicateMIDs      uint64 `json:"duplicate_mids"`
	Outstanding        int64  `json:"outstanding"`
}

func snapshotCounters(c *counters) counterSnapshot {
	return counterSnapshot{
		ConnectAttempts:    atomic.LoadUint64(&c.ConnectAttempts),
		ConnectSuccess:     atomic.LoadUint64(&c.ConnectSuccess),
		ConnectErrors:      atomic.LoadUint64(&c.ConnectErrors),
		CurrentConnections: atomic.LoadInt64(&c.CurrentConnections),
		SendAttempts:       atomic.LoadUint64(&c.SendAttempts),
		SendSuccess:        atomic.LoadUint64(&c.SendSuccess),
		SendCanceled:       atomic.LoadUint64(&c.SendCanceled),
		SendErrors:         atomic.LoadUint64(&c.SendErrors),
		AckTimeouts:        atomic.LoadUint64(&c.AckTimeouts),
		ServerAcks:         atomic.LoadUint64(&c.ServerAcks),
		Received:           atomic.LoadUint64(&c.Received),
		DuplicateMessages:  atomic.LoadUint64(&c.DuplicateMessages),
		UnexpectedMessages: atomic.LoadUint64(&c.UnexpectedMessages),
		ContentErrors:      atomic.LoadUint64(&c.ContentErrors),
		Delivered:          atomic.LoadUint64(&c.Delivered),
		AutoAcks:           atomic.LoadUint64(&c.AutoAcks),
		AutoAckErrors:      atomic.LoadUint64(&c.AutoAckErrors),
		ProtocolErrors:     atomic.LoadUint64(&c.ProtocolErrors),
		UnexpectedAcks:     atomic.LoadUint64(&c.UnexpectedAcks),
		DuplicateMIDs:      atomic.LoadUint64(&c.DuplicateMIDs),
		Outstanding:        atomic.LoadInt64(&c.Outstanding),
	}
}

type metrics struct {
	counters   counters
	Connect    *latencyHistogram
	Ack        *latencyHistogram
	Delivery   *latencyHistogram
	RoundTrip  *latencyHistogram
	errorsMu   sync.Mutex
	errors     map[string]uint64
	samples    []string
	maxSamples int
	midMu      sync.Mutex
	mids       map[int64]struct{}
}

func newMetrics(maxSamples int) *metrics {
	return &metrics{
		Connect:    newLatencyHistogram(),
		Ack:        newLatencyHistogram(),
		Delivery:   newLatencyHistogram(),
		RoundTrip:  newLatencyHistogram(),
		errors:     make(map[string]uint64),
		maxSamples: maxSamples,
		mids:       make(map[int64]struct{}),
	}
}

func (m *metrics) recordError(kind string, err error) {
	m.errorsMu.Lock()
	defer m.errorsMu.Unlock()
	m.errors[kind]++
	if len(m.samples) < m.maxSamples {
		m.samples = append(m.samples, fmt.Sprintf("%s: %v", kind, err))
	}
}

func (m *metrics) observeMID(mid int64) {
	if mid == 0 {
		return
	}
	m.midMu.Lock()
	defer m.midMu.Unlock()
	if _, exists := m.mids[mid]; exists {
		atomic.AddUint64(&m.counters.DuplicateMIDs, 1)
		return
	}
	m.mids[mid] = struct{}{}
}

type report struct {
	Config       publicConfig             `json:"config"`
	StartedAt    time.Time                `json:"started_at"`
	DurationNS   time.Duration            `json:"duration_ns"`
	ActivePairs  int                      `json:"active_pairs"`
	Counters     counterSnapshot          `json:"counters"`
	Latencies    map[string]latencyReport `json:"latencies"`
	Errors       map[string]uint64        `json:"errors"`
	ErrorSamples []string                 `json:"error_samples"`
}

func (m *metrics) report(config config, started time.Time, elapsed time.Duration, activePairs int) report {
	m.errorsMu.Lock()
	errorsCopy := make(map[string]uint64, len(m.errors))
	for kind, count := range m.errors {
		errorsCopy[kind] = count
	}
	samples := append([]string(nil), m.samples...)
	m.errorsMu.Unlock()
	return report{
		Config:      config.public(),
		StartedAt:   started,
		DurationNS:  elapsed,
		ActivePairs: activePairs,
		Counters:    snapshotCounters(&m.counters),
		Latencies: map[string]latencyReport{
			"connect":       m.Connect.snapshot(),
			"server_ack":    m.Ack.snapshot(),
			"delivery":      m.Delivery.snapshot(),
			"ack_roundtrip": m.RoundTrip.snapshot(),
		},
		Errors:       errorsCopy,
		ErrorSamples: samples,
	}
}

func (r report) json() ([]byte, error) {
	return json.MarshalIndent(r, "", "  ")
}

func (r report) summary() string {
	ack := r.Latencies["server_ack"]
	delivery := r.Latencies["delivery"]
	actualRate := 0.0
	if r.DurationNS > 0 {
		actualRate = float64(r.Counters.SendSuccess) / r.DurationNS.Seconds()
	}
	return fmt.Sprintf(
		"connections=%d pairs=%d sent=%d rate=%.2f/s ack=%d received=%d delivered=%d send_errors=%d outstanding=%d duplicate_mid=%d ack_p99=%.2fms delivery_p99=%.2fms",
		r.Counters.ConnectSuccess,
		r.ActivePairs,
		r.Counters.SendSuccess,
		actualRate,
		r.Counters.ServerAcks,
		r.Counters.Received,
		r.Counters.Delivered,
		r.Counters.SendErrors,
		r.Counters.Outstanding,
		r.Counters.DuplicateMIDs,
		ack.P99MS,
		delivery.P99MS,
	)
}

func (m *metrics) sortedErrorCounts() []string {
	m.errorsMu.Lock()
	defer m.errorsMu.Unlock()
	keys := make([]string, 0, len(m.errors))
	for key := range m.errors {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]string, 0, len(keys))
	for _, key := range keys {
		result = append(result, fmt.Sprintf("%s=%d", key, m.errors[key]))
	}
	return result
}
