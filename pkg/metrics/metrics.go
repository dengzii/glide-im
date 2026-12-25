// Package metrics contains Glide's process-wide Prometheus instrumentation.
// Label values must remain bounded; never use user IDs, message IDs, channel IDs,
// credentials, tickets, or raw error strings as labels.
package metrics

import (
	"fmt"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/glide-im/glide/pkg/messages"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const namespace = "glide"

var (
	connections = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "connections",
		Help:      "Current WebSocket connections by authentication state.",
	}, []string{"state"})
	connectionsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "connections_total",
		Help:      "WebSocket connection lifecycle events by event and state.",
	}, []string{"event", "state"})
	authTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "auth_total",
		Help:      "Authentication attempts by bounded result.",
	}, []string{"result"})
	authDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "auth_duration_seconds",
		Help:      "Authentication processing duration.",
		Buckets:   []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1},
	}, []string{"result"})
	messagesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "messages_total",
		Help:      "Successfully read or written WebSocket messages by direction and action.",
	}, []string{"direction", "action"})
	handlerDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "handler_duration_seconds",
		Help:      "Asynchronous message handler execution duration.",
		Buckets:   []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"action", "result"})
	handlerErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "handler_errors_total",
		Help:      "Message handler errors by action.",
	}, []string{"action"})
	workerPoolRejections = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "worker_pool_rejections_total",
		Help:      "Message submissions rejected by the nonblocking worker pool.",
	})
	outboundQueueMessages = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "outbound_queue_messages",
		Help:      "Aggregate number of messages currently queued for WebSocket writes.",
	})
	outboundEnqueueTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "outbound_enqueue_total",
		Help:      "Outbound queue operations by bounded result.",
	}, []string{"result"})
	websocketErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "websocket_errors_total",
		Help:      "WebSocket read, write and encode errors by operation and bounded kind.",
	}, []string{"operation", "kind"})
	heartbeatTimeouts = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "heartbeat_timeouts_total",
		Help:      "Connections closed after exceeding the heartbeat loss limit.",
	})
	kickouts = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "kickouts_total",
		Help:      "Existing connections kicked out by duplicate authentication.",
	})
	storeDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: namespace,
		Name:      "store_duration_seconds",
		Help:      "Message and subscription store operation duration.",
		Buckets:   []float64{0.0001, 0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
	}, []string{"backend", "operation", "result"})
	channelQueueMessages = promauto.NewGauge(prometheus.GaugeOpts{
		Namespace: namespace,
		Name:      "channel_queue_messages",
		Help:      "Aggregate number of reserved channel publication slots.",
	})
	channelPublishTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "channel_publish_total",
		Help:      "Channel publication attempts by bounded result.",
	}, []string{"result"})
	channelDeliveryTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "channel_delivery_total",
		Help:      "Channel fan-out results by bounded result.",
	}, []string{"result"})
	channelNotificationFailures = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: namespace,
		Name:      "channel_notification_failures_total",
		Help:      "Best-effort membership notification failures.",
	})
)

// Pre-resolved metric children. WithLabelValues takes the vector mutex and
// hashes labels on every call, which shows up in profiles at high message
// rates. All label values are bounded (see the package comment), so children
// are created once at init and read lock-free afterwards. Maps are never
// written after init. Unexpected label values fall back to WithLabelValues.
var (
	msgIn              map[string]prometheus.Counter
	msgOut             map[string]prometheus.Counter
	handlerObs         map[string]map[string]prometheus.Observer
	handlerErrs        map[string]prometheus.Counter
	authCnt            map[string]prometheus.Counter
	authObs            map[string]prometheus.Observer
	outboundCnt        map[string]prometheus.Counter
	wsErrs             map[string]map[string]prometheus.Counter
	storeObs           map[string]map[string]map[string]prometheus.Observer
	connGauges         map[string]prometheus.Gauge
	connTotals         map[string]map[string]prometheus.Counter
	channelPublishCnt  map[string]prometheus.Counter
	channelDeliveryCnt map[string]prometheus.Counter
)

func init() {
	msgIn = make(map[string]prometheus.Counter, len(knownActions))
	msgOut = make(map[string]prometheus.Counter, len(knownActions))
	handlerObs = make(map[string]map[string]prometheus.Observer, len(knownActions))
	handlerErrs = make(map[string]prometheus.Counter, len(knownActions))
	for _, action := range knownActions {
		msgIn[action] = messagesTotal.WithLabelValues("in", action)
		msgOut[action] = messagesTotal.WithLabelValues("out", action)
		handlerErrs[action] = handlerErrors.WithLabelValues(action)
		results := make(map[string]prometheus.Observer, 3)
		for _, result := range []string{"success", "panic", "unhandled"} {
			results[result] = handlerDuration.WithLabelValues(action, result)
		}
		handlerObs[action] = results
	}
	authCnt = make(map[string]prometheus.Counter, 5)
	authObs = make(map[string]prometheus.Observer, 5)
	for _, result := range []string{"success", "invalid_message", "expired", "replay", "failed"} {
		authCnt[result] = authTotal.WithLabelValues(result)
		authObs[result] = authDuration.WithLabelValues(result)
	}
	outboundCnt = make(map[string]prometheus.Counter, 3)
	for _, result := range []string{"success", "full", "closed"} {
		outboundCnt[result] = outboundEnqueueTotal.WithLabelValues(result)
	}
	wsErrs = make(map[string]map[string]prometheus.Counter, 2)
	for _, operation := range []string{"read", "write"} {
		kinds := make(map[string]prometheus.Counter, 3)
		for _, kind := range []string{"io", "decode", "encode"} {
			kinds[kind] = websocketErrors.WithLabelValues(operation, kind)
		}
		wsErrs[operation] = kinds
	}
	storeObs = make(map[string]map[string]map[string]prometheus.Observer, 3)
	for _, backend := range []string{"idle", "mysql", "kafka"} {
		operations := make(map[string]map[string]prometheus.Observer, 4)
		for _, operation := range []string{"store_message", "store_offline", "next_segment_sequence", "store_channel_message"} {
			results := make(map[string]prometheus.Observer, 2)
			for _, result := range []string{"success", "error"} {
				results[result] = storeDuration.WithLabelValues(backend, operation, result)
			}
			operations[operation] = results
		}
		storeObs[backend] = operations
	}
	connGauges = make(map[string]prometheus.Gauge, 2)
	connTotals = make(map[string]map[string]prometheus.Counter, 2)
	for _, state := range []string{"temporary", "authenticated"} {
		connGauges[state] = connections.WithLabelValues(state)
	}
	for _, event := range []string{"opened", "closed"} {
		states := make(map[string]prometheus.Counter, 2)
		for _, state := range []string{"temporary", "authenticated"} {
			states[state] = connectionsTotal.WithLabelValues(event, state)
		}
		connTotals[event] = states
	}
	channelPublishCnt = make(map[string]prometheus.Counter, 4)
	for _, result := range []string{"accepted", "full", "closed", "store_error"} {
		channelPublishCnt[result] = channelPublishTotal.WithLabelValues(result)
	}
	channelDeliveryCnt = make(map[string]prometheus.Counter, 2)
	for _, result := range []string{"success", "undelivered"} {
		channelDeliveryCnt[result] = channelDeliveryTotal.WithLabelValues(result)
	}
}

func ConnectionOpened() {
	connGauges["temporary"].Inc()
	connTotals["opened"]["temporary"].Inc()
}

func ConnectionAuthenticated() {
	connGauges["temporary"].Dec()
	connGauges["authenticated"].Inc()
}

func ConnectionClosed(authenticated bool) {
	state := "temporary"
	if authenticated {
		state = "authenticated"
	}
	connGauges[state].Dec()
	connTotals["closed"][state].Inc()
}

func ObserveAuthentication(result string, duration time.Duration) {
	if counter, ok := authCnt[result]; ok {
		counter.Inc()
		authObs[result].Observe(duration.Seconds())
		return
	}
	authTotal.WithLabelValues(result).Inc()
	authDuration.WithLabelValues(result).Observe(duration.Seconds())
}

func MessageRead(action string) {
	action = MetricAction(action)
	if counter, ok := msgIn[action]; ok {
		counter.Inc()
		return
	}
	messagesTotal.WithLabelValues("in", action).Inc()
}

func MessageWritten(action string) {
	action = MetricAction(action)
	if counter, ok := msgOut[action]; ok {
		counter.Inc()
		return
	}
	messagesTotal.WithLabelValues("out", action).Inc()
}

func ObserveHandler(action string, result string, duration time.Duration) {
	action = MetricAction(action)
	if results, ok := handlerObs[action]; ok {
		if observer, ok := results[result]; ok {
			observer.Observe(duration.Seconds())
			return
		}
	}
	handlerDuration.WithLabelValues(action, result).Observe(duration.Seconds())
}

func HandlerError(action string) {
	action = MetricAction(action)
	if counter, ok := handlerErrs[action]; ok {
		counter.Inc()
		return
	}
	handlerErrors.WithLabelValues(action).Inc()
}

func WorkerPoolRejected() {
	workerPoolRejections.Inc()
}

func OutboundEnqueued() {
	outboundQueueMessages.Inc()
	outboundCnt["success"].Inc()
}

func OutboundDequeued() {
	outboundQueueMessages.Dec()
}

func OutboundDiscarded(count int) {
	if count > 0 {
		outboundQueueMessages.Sub(float64(count))
	}
}

func OutboundQueueFull() {
	outboundCnt["full"].Inc()
}

func OutboundQueueClosed() {
	outboundCnt["closed"].Inc()
}

func WebSocketError(operation, kind string) {
	if kinds, ok := wsErrs[operation]; ok {
		if counter, ok := kinds[kind]; ok {
			counter.Inc()
			return
		}
	}
	websocketErrors.WithLabelValues(operation, kind).Inc()
}

func HeartbeatTimeout() {
	heartbeatTimeouts.Inc()
}

func Kickout() {
	kickouts.Inc()
}

func ObserveStore(backend, operation string, started time.Time, err error) {
	result := "success"
	if err != nil {
		result = "error"
	}
	if operations, ok := storeObs[backend]; ok {
		if results, ok := operations[operation]; ok {
			if observer, ok := results[result]; ok {
				observer.Observe(time.Since(started).Seconds())
				return
			}
		}
	}
	storeDuration.WithLabelValues(backend, operation, result).Observe(time.Since(started).Seconds())
}

func ChannelQueueReserved() {
	channelQueueMessages.Inc()
}

func ChannelQueueReleased() {
	channelQueueMessages.Dec()
}

func ChannelPublishResult(result string) {
	if counter, ok := channelPublishCnt[result]; ok {
		counter.Inc()
	}
}

func ChannelDeliveryResult(result string) {
	if counter, ok := channelDeliveryCnt[result]; ok {
		counter.Inc()
	}
}

func ChannelNotificationFailed() {
	channelNotificationFailures.Inc()
}

// knownActions is the bounded action label whitelist, shared by MetricAction
// and the init-time metric child pre-resolution.
var knownActions = []string{
	string(messages.ActionHello),
	string(messages.ActionHeartbeat),
	string(messages.ActionAuthenticate),
	string(messages.ActionChatMessage),
	string(messages.ActionChatMessageResend),
	string(messages.ActionGroupMessage),
	string(messages.ActionGroupNotify),
	string(messages.ActionClientCustom),
	string(messages.ActionAckRequest),
	string(messages.ActionAckGroupMsg),
	string(messages.ActionAckMessage),
	string(messages.ActionAckNotify),
	string(messages.AckOffline),
	string(messages.ActionApiGroupMembers),
	string(messages.ActionApiSubUserState),
	string(messages.ActionNotifyError),
	string(messages.ActionNotifySuccess),
	string(messages.ActionNotifyKickOut),
	string(messages.ActionNotifyForbidden),
	string(messages.ActionNotifyUnauthenticated),
	string(messages.ActionNotifyUserState),
	string(messages.ActionNotifyUnknownAction),
	string(messages.ActionApiFailed),
	string(messages.ActionApiSuccess),
	string(messages.ActionInternalOnline),
	string(messages.ActionInternalOffline),
	"unknown",
}

// MetricAction limits action labels to the public protocol and known internal
// events. Arbitrary client-provided actions are collapsed into "unknown".
func MetricAction(action string) string {
	for _, known := range knownActions {
		if known == action {
			return action
		}
	}
	return "unknown"
}

// Handler serves the default Prometheus registry, including Go runtime and
// process collectors in addition to Glide's custom metrics.
func Handler() http.Handler {
	return promhttp.Handler()
}

// ListenAndServe starts a dedicated metrics HTTP server with a private mux.
// pprof endpoints share the metrics port and must stay behind the same network
// access restrictions; they expose process internals.
func ListenAndServe(addr string, port int) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", Handler())
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	server := &http.Server{
		Addr:              fmt.Sprintf("%s:%d", addr, port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		// CPU profiles and traces can run longer than a metrics scrape.
		WriteTimeout: 2 * time.Minute,
		IdleTimeout:  60 * time.Second,
	}
	return server.ListenAndServe()
}
