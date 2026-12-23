// Package metrics contains Glide's process-wide Prometheus instrumentation.
// Label values must remain bounded; never use user IDs, message IDs, channel IDs,
// credentials, tickets, or raw error strings as labels.
package metrics

import (
	"fmt"
	"net/http"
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
)

func ConnectionOpened() {
	connections.WithLabelValues("temporary").Inc()
	connectionsTotal.WithLabelValues("opened", "temporary").Inc()
}

func ConnectionAuthenticated() {
	connections.WithLabelValues("temporary").Dec()
	connections.WithLabelValues("authenticated").Inc()
}

func ConnectionClosed(authenticated bool) {
	state := "temporary"
	if authenticated {
		state = "authenticated"
	}
	connections.WithLabelValues(state).Dec()
	connectionsTotal.WithLabelValues("closed", state).Inc()
}

func ObserveAuthentication(result string, duration time.Duration) {
	authTotal.WithLabelValues(result).Inc()
	authDuration.WithLabelValues(result).Observe(duration.Seconds())
}

func MessageRead(action string) {
	messagesTotal.WithLabelValues("in", MetricAction(action)).Inc()
}

func MessageWritten(action string) {
	messagesTotal.WithLabelValues("out", MetricAction(action)).Inc()
}

func ObserveHandler(action string, result string, duration time.Duration) {
	handlerDuration.WithLabelValues(MetricAction(action), result).Observe(duration.Seconds())
}

func HandlerError(action string) {
	handlerErrors.WithLabelValues(MetricAction(action)).Inc()
}

func WorkerPoolRejected() {
	workerPoolRejections.Inc()
}

func OutboundEnqueued() {
	outboundQueueMessages.Inc()
	outboundEnqueueTotal.WithLabelValues("success").Inc()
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
	outboundEnqueueTotal.WithLabelValues("full").Inc()
}

func OutboundQueueClosed() {
	outboundEnqueueTotal.WithLabelValues("closed").Inc()
}

func WebSocketError(operation, kind string) {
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
	storeDuration.WithLabelValues(backend, operation, result).Observe(time.Since(started).Seconds())
}

// MetricAction limits action labels to the public protocol and known internal
// events. Arbitrary client-provided actions are collapsed into "unknown".
func MetricAction(action string) string {
	switch messages.Action(action) {
	case messages.ActionHello,
		messages.ActionHeartbeat,
		messages.ActionAuthenticate,
		messages.ActionChatMessage,
		messages.ActionChatMessageResend,
		messages.ActionGroupMessage,
		messages.ActionGroupNotify,
		messages.ActionClientCustom,
		messages.ActionAckRequest,
		messages.ActionAckGroupMsg,
		messages.ActionAckMessage,
		messages.ActionAckNotify,
		messages.AckOffline,
		messages.ActionApiGroupMembers,
		messages.ActionApiSubUserState,
		messages.ActionNotifyError,
		messages.ActionNotifySuccess,
		messages.ActionNotifyKickOut,
		messages.ActionNotifyForbidden,
		messages.ActionNotifyUnauthenticated,
		messages.ActionNotifyUserState,
		messages.ActionNotifyUnknownAction,
		messages.ActionApiFailed,
		messages.ActionApiSuccess,
		messages.ActionInternalOnline,
		messages.ActionInternalOffline:
		return action
	default:
		return "unknown"
	}
}

// Handler serves the default Prometheus registry, including Go runtime and
// process collectors in addition to Glide's custom metrics.
func Handler() http.Handler {
	return promhttp.Handler()
}

// ListenAndServe starts a dedicated metrics HTTP server with a private mux.
func ListenAndServe(addr string, port int) error {
	mux := http.NewServeMux()
	mux.Handle("/metrics", Handler())
	server := &http.Server{
		Addr:              fmt.Sprintf("%s:%d", addr, port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return server.ListenAndServe()
}
