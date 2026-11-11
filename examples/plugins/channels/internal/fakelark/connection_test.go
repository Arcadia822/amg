package fakelark

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

func TestWebsocketReplacementDropsClosedConnection(t *testing.T) {
	platform := New(t)
	endpoint := "ws" + strings.TrimPrefix(platform.URL(), "http") + "/ws"
	first, _, err := websocket.DefaultDialer.Dial(endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		platform.mu.Lock()
		remaining := len(platform.conns)
		platform.mu.Unlock()
		if remaining == 0 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("the closed plugin generation remained in the fake platform's live connection set")
		case <-ticker.C:
		}
	}
	if err := platform.push("im.message.receive_v1", map[string]string{"text": "no recipient"}); err == nil {
		t.Fatal("a platform event with no live connection must still fail")
	}
	replacement, _, err := websocket.DefaultDialer.Dial(endpoint, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	type receivedFrame struct {
		payload []byte
		err     error
	}
	received := make(chan receivedFrame, 1)
	go func() {
		_, payload, err := replacement.ReadMessage()
		received <- receivedFrame{payload, err}
	}()
	if err := platform.push("im.message.receive_v1", map[string]string{"text": "replacement delivery"}); err != nil {
		t.Fatalf("a closed prior generation must not fail delivery to its replacement: %v", err)
	}
	select {
	case result := <-received:
		if result.err != nil {
			t.Fatal(result.err)
		}
		var frame larkws.Frame
		if err := frame.Unmarshal(result.payload); err != nil {
			t.Fatal(err)
		}
		var envelope struct {
			Event struct {
				Text string `json:"text"`
			} `json:"event"`
		}
		if err := json.Unmarshal(frame.Payload, &envelope); err != nil || envelope.Event.Text != "replacement delivery" {
			t.Fatalf("replacement did not receive the original platform payload: %s %v", frame.Payload, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the replacement plugin generation received no platform event")
	}
}
