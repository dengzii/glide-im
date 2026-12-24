package messages

import (
	"encoding/json"
	"testing"
)

// The wire codec must stay byte-compatible with encoding/json clients (SDKs,
// older servers). Verify cross-decoding in both directions, HTML escaping,
// map-key ordering, and the raw-bytes Data passthrough.

func TestCodecCrossCompatibleWithStdlib(t *testing.T) {
	original := NewMessage(7, ActionChatMessage, &ChatMessage{
		CliMid:  "cli-1",
		Type:    1,
		Content: `<html>&"quotes" and unicode 你好`,
	})
	original.From = "900000"
	original.To = "900001"
	original.Ticket = "a94a8fe5ccb19ba61c4c0873d391e987982fbbd3"
	original.Extra = map[string]string{"z": "1", "a": "2"}

	sonicBytes, err := JsonCodec.Encode(original)
	if err != nil {
		t.Fatal(err)
	}
	stdBytes, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	if string(sonicBytes) != string(stdBytes) {
		t.Fatalf("wire bytes differ:\nsonic: %s\nstd:   %s", sonicBytes, stdBytes)
	}

	// sonic-encoded → stdlib-decoded
	var viaStd GlideMessage
	if err := json.Unmarshal(sonicBytes, &viaStd); err != nil {
		t.Fatal(err)
	}
	// stdlib-encoded → sonic-decoded
	var viaSonic GlideMessage
	if err := JsonCodec.Decode(stdBytes, &viaSonic); err != nil {
		t.Fatal(err)
	}
	for _, m := range []*GlideMessage{&viaStd, &viaSonic} {
		var chat ChatMessage
		if err := m.Data.Deserialize(&chat); err != nil {
			t.Fatal(err)
		}
		if chat.Content != original.Data.des.(*ChatMessage).Content {
			t.Fatalf("content mismatch: %q", chat.Content)
		}
		if m.To != "900001" || m.Ticket != original.Ticket || m.Seq != 7 {
			t.Fatalf("envelope mismatch: %+v", m)
		}
	}
}

func TestCodecAckRoundTrip(t *testing.T) {
	ack := NewMessage(0, ActionAckMessage, &AckMessage{
		CliMid: "cli-2",
		Mid:    123456789012345,
		Seq:    42,
		From:   "900001",
	})
	data, err := JsonCodec.Encode(ack)
	if err != nil {
		t.Fatal(err)
	}
	std, err := json.Marshal(ack)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != string(std) {
		t.Fatalf("ack wire bytes differ:\nsonic: %s\nstd:   %s", data, std)
	}
	var decoded GlideMessage
	if err := JsonCodec.Decode(data, &decoded); err != nil {
		t.Fatal(err)
	}
	var got AckMessage
	if err := decoded.Data.Deserialize(&got); err != nil {
		t.Fatal(err)
	}
	if got.Mid != 123456789012345 || got.CliMid != "cli-2" || got.Seq != 42 {
		t.Fatalf("ack mismatch: %+v", got)
	}
}

func TestCodecRawDataPassthrough(t *testing.T) {
	// Inbound messages carry Data as raw bytes; re-encoding must embed them
	// verbatim (Data.MarshalJSON []byte path).
	raw := `{"cliMid":"x","type":1,"content":"hi"}`
	m := NewEmptyMessage()
	m.Action = string(ActionChatMessage)
	m.Data = NewData([]byte(raw))
	data, err := JsonCodec.Encode(m)
	if err != nil {
		t.Fatal(err)
	}
	std, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != string(std) {
		t.Fatalf("raw passthrough differs:\nsonic: %s\nstd:   %s", data, std)
	}
}
