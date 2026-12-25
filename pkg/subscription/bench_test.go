package subscription

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/glide-im/glide/pkg/logger"
	"github.com/glide-im/glide/pkg/messages"
	"go.uber.org/zap/zapcore"
)

// benchmarkGate is called by the channel's single fan-out worker. The done
// channel establishes a happens-before edge, so no atomic counter is needed on
// the delivery hot path.
type benchmarkGate struct {
	mockGate
	remaining int64
	done      chan struct{}
}

func newBenchmarkGate() *benchmarkGate {
	return &benchmarkGate{done: make(chan struct{})}
}

func (g *benchmarkGate) EnqueueMessageToUser(string, *messages.GlideMessage) bool {
	g.remaining--
	if g.remaining == 0 {
		close(g.done)
	}
	return true
}

// BenchmarkChannelPublishFanout measures complete notification fan-out, not
// merely the time needed to append a message to the channel queue.
func BenchmarkChannelPublishFanout(b *testing.B) {
	for _, subscribers := range []int{1, 10, 100, 1000} {
		b.Run(fmt.Sprintf("subscribers=%d", subscribers), func(b *testing.B) {
			runChannelPublishBenchmark(b, benchmarkChannelOptions{
				subscribers: subscribers,
				publishers:  1,
				messageType: TypeNotify,
				segmentLen:  10000,
			})
		})
	}
}

// BenchmarkChannelPublishConcurrent measures publisher contention with a fixed
// fan-out of 100 recipients per message.
func BenchmarkChannelPublishConcurrent(b *testing.B) {
	for _, publishers := range []int{1, 4, 16, 64} {
		b.Run(fmt.Sprintf("publishers=%d", publishers), func(b *testing.B) {
			runChannelPublishBenchmark(b, benchmarkChannelOptions{
				subscribers: 100,
				publishers:  publishers,
				messageType: TypeNotify,
				segmentLen:  10000,
			})
		})
	}
}

// BenchmarkChannelChatStore measures the serialized sequence allocation,
// persistence, queue insertion, and delivery path used by chat messages.
func BenchmarkChannelChatStore(b *testing.B) {
	for _, segmentLen := range []int64{10, 100, 10000} {
		b.Run(fmt.Sprintf("segment=%d", segmentLen), func(b *testing.B) {
			runChannelPublishBenchmark(b, benchmarkChannelOptions{
				subscribers: 10,
				publishers:  4,
				messageType: TypeMessage,
				segmentLen:  segmentLen,
			})
		})
	}
}

type benchmarkChannelOptions struct {
	subscribers int
	publishers  int
	messageType MessageType
	segmentLen  int64
}

func runChannelPublishBenchmark(b *testing.B, options benchmarkChannelOptions) {
	b.Helper()
	silenceBenchmarkLogs(b)

	gateway := newBenchmarkGate()
	channel, err := NewChannel(
		"benchmark",
		gateway,
		&mockStore{},
		&mockSeqStore{segmentLen: options.segmentLen},
	)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = channel.Close() })

	for i := 0; i < options.subscribers; i++ {
		id := SubscriberID(fmt.Sprintf("subscriber-%d", i))
		if err := channel.Subscribe(id, normalOptions()); err != nil {
			b.Fatal(err)
		}
	}

	// Each publisher owns its message. Publish mutates TypeMessage envelopes
	// when assigning Seq, so sharing one between goroutines would be invalid.
	messagesPerPublisher := make([]*PublishMessage, options.publishers)
	for i := range messagesPerPublisher {
		messagesPerPublisher[i] = newBenchmarkMessage(options.messageType)
	}

	gateway.remaining = int64(b.N) * int64(options.subscribers)
	start := make(chan struct{})
	errs := make(chan error, options.publishers)
	var retries atomic.Int64
	var publishers sync.WaitGroup

	for publisher := 0; publisher < options.publishers; publisher++ {
		operations := b.N / options.publishers
		if publisher < b.N%options.publishers {
			operations++
		}

		publishers.Add(1)
		go func(message *PublishMessage, operations int) {
			defer publishers.Done()
			<-start
			for i := 0; i < operations; i++ {
				for {
					err := channel.Publish(message)
					if err == nil {
						break
					}
					if !errors.Is(err, errNotifyQueueFull) && !errors.Is(err, errMessageQueueFull) {
						select {
						case errs <- err:
						default:
						}
						return
					}
					retries.Add(1)
					runtime.Gosched()
				}
			}
		}(messagesPerPublisher[publisher], operations)
	}

	b.ReportAllocs()
	b.ResetTimer()
	close(start)
	publishers.Wait()

	select {
	case err := <-errs:
		b.StopTimer()
		b.Fatal(err)
	default:
	}

	// Publish is asynchronous. Waiting for every recipient ensures the result
	// includes queue drain and fan-out rather than just producer throughput.
	<-gateway.done
	b.StopTimer()

	b.ReportMetric(float64(retries.Load())/float64(b.N), "retries/op")
	b.ReportMetric(float64(options.subscribers), "recipients/msg")
}

func silenceBenchmarkLogs(b *testing.B) {
	b.Helper()

	// Per-message INFO logs otherwise dominate both console output and benchmark
	// results. Preserve the caller's configured level and restore it afterwards.
	core := logger.Zap.Core()
	previous := "error"
	switch {
	case core.Enabled(zapcore.DebugLevel):
		previous = "debug"
	case core.Enabled(zapcore.InfoLevel):
		previous = "info"
	case core.Enabled(zapcore.WarnLevel):
		previous = "warn"
	}
	if err := logger.SetLevel("error"); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = logger.SetLevel(previous) })
}

func newBenchmarkMessage(messageType MessageType) *PublishMessage {
	if messageType == TypeMessage {
		return &PublishMessage{
			From: "subscriber-0",
			Type: TypeMessage,
			Message: messages.NewMessage(0, messages.ActionGroupMessage, &messages.ChatMessage{
				Content: "benchmark message",
			}),
		}
	}
	return validNotify("subscriber-0")
}
