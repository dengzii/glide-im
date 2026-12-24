package conn

import (
	"github.com/gorilla/websocket"
	"testing"
	"time"
)

func TestConnect(t *testing.T) {
	if testing.Short() {
		t.Skip("manual integration test: requires a running gateway at ws://127.0.0.1:8083/ws")
	}

	dialer := websocket.Dialer{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
	}

	conn, _, err := dialer.Dial("ws://127.0.0.1:8083/ws", nil)
	if err != nil {
		// Fatal, not Error: continuing with a nil conn panics in the reader
		// goroutine when no local gateway is running.
		t.Fatal(err)
	}
	go func() {
		for {
			messageType, p, e := conn.ReadMessage()
			if e != nil {
				break
			}
			t.Log(messageType, string(p))
		}

	}()

	order := 0
	for true {
		time.Sleep(time.Second * 3)
		msg := struct {
			Order int
			Msg   string
		}{Order: order, Msg: "msg here"}
		order++
		e := conn.WriteJSON(msg)
		if e != nil {
			t.Error(e)
		}
	}

	time.Sleep(time.Hour)
}
