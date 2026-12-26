package vk

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type pollRecordingBackend struct {
	recordingBackend
	got chan string
}

func (b *pollRecordingBackend) ProcessMessage(ctx context.Context, message string, peerID int64) (string, error) {
	b.got <- message
	return "", nil
}

func TestPollMainPeerHistoryProcessesAppMessage(t *testing.T) {
	var calls int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "messages.getHistory") {
			n := atomic.AddInt32(&calls, 1)
			if n == 1 {
				fmt.Fprint(w, `{"response":{"items":[`+
					`{"id":601,"peer_id":2000000003,"from_id":-240409991,"out":1,"payload":"{\"sender\":\"bot\"}","text":"old"}`+
					`]}}`)
			} else {
				fmt.Fprint(w, `{"response":{"items":[`+
					`{"id":602,"peer_id":2000000003,"from_id":-240409991,"out":1,"payload":"{\"sender\":\"user\"}","text":"hello"},`+
					`{"id":601,"peer_id":2000000003,"from_id":-240409991,"out":1,"payload":"{\"sender\":\"bot\"}","text":"old"}`+
					`]}}`)
			}
			return
		}
		fmt.Fprint(w, `{"response":1}`)
	}))
	defer srv.Close()

	c := NewBotClient("test-token")
	c.baseURL = srv.URL + "/method/"
	backend := &pollRecordingBackend{got: make(chan string, 1)}
	h := NewBotHandler(c, backend, nil, 2000000003, 0, t.TempDir(), nil)
	h.SetStateDir(t.TempDir())

	oldInterval := historyPollInterval
	historyPollInterval = 20 * time.Millisecond
	defer func() { historyPollInterval = oldInterval }()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.pollMainPeerHistory(ctx)
	}()

	select {
	case got := <-backend.got:
		if got != "hello" {
			t.Fatalf("history message = %q, want hello", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for history message")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("history poller did not stop")
	}
}
