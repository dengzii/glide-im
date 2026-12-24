package messages

import (
	"encoding/json"
	"testing"

	"github.com/bytedance/sonic"
)

// Representative wire messages: inbound chat (with ticket), outbound ack and
// delivery. Sizes match the loadtest profile (~300-600B frames).
func benchChat() *GlideMessage {
	m := NewMessage(42, ActionChatMessage, &ChatMessage{
		CliMid:  "550e8400-e29b-41d4-a716-446655440000",
		Type:    1,
		Content: "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx",
	})
	m.To = "900001"
	m.Ticket = "a94a8fe5ccb19ba61c4c0873d391e987982fbbd3"
	return m
}

func benchAck() *GlideMessage {
	return NewMessage(0, ActionAckMessage, &AckMessage{
		CliMid: "550e8400-e29b-41d4-a716-446655440000",
		Mid:    123456789012345,
		Seq:    42,
		From:   "900001",
	})
}

func BenchmarkEncodeChatStdlib(b *testing.B) {
	m := benchChat()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := json.Marshal(m); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeChatSonic(b *testing.B) {
	m := benchChat()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := sonic.Marshal(m); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeAckStdlib(b *testing.B) {
	m := benchAck()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := json.Marshal(m); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeAckSonic(b *testing.B) {
	m := benchAck()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := sonic.Marshal(m); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeChatStdlib(b *testing.B) {
	data, _ := json.Marshal(benchChat())
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		m := NewEmptyMessage()
		if err := json.Unmarshal(data, m); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkDecodeChatSonic(b *testing.B) {
	data, _ := json.Marshal(benchChat())
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		m := NewEmptyMessage()
		if err := sonic.Unmarshal(data, m); err != nil {
			b.Fatal(err)
		}
	}
}
