package vk

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type peerCall struct {
	peerID int64
	text   string
}

type instanceBackend struct {
	namedSessionsStub
	mu        sync.Mutex
	messages  []peerCall
	widgets   []peerCall
	messageCh chan peerCall
	widgetCh  chan peerCall
}

func newInstanceBackend() *instanceBackend {
	return &instanceBackend{
		messageCh: make(chan peerCall, 8),
		widgetCh:  make(chan peerCall, 8),
	}
}

func (b *instanceBackend) EnsureSession(peerID int64) {}
func (b *instanceBackend) ProcessMessage(ctx context.Context, message string, peerID int64) (string, error) {
	call := peerCall{peerID: peerID, text: message}
	b.mu.Lock()
	b.messages = append(b.messages, call)
	b.mu.Unlock()
	b.messageCh <- call
	return "", nil
}
func (b *instanceBackend) ProcessMessageSilent(ctx context.Context, message string, peerID int64) (string, error) {
	call := peerCall{peerID: peerID, text: message}
	b.mu.Lock()
	b.widgets = append(b.widgets, call)
	b.mu.Unlock()
	b.widgetCh <- call
	return "widget-answer", nil
}
func (b *instanceBackend) ResetSession(ctx context.Context, peerID int64, workdir string) error {
	return nil
}
func (b *instanceBackend) Status(ctx context.Context, peerID int64) (string, error) {
	return "", nil
}
func (b *instanceBackend) Models(ctx context.Context, peerID int64) ([]ModelRef, string, error) {
	return nil, "", nil
}
func (b *instanceBackend) SetModel(ctx context.Context, peerID int64, ref string) error {
	return nil
}
func (b *instanceBackend) SetGoal(ctx context.Context, peerID int64, objective string) error {
	return nil
}
func (b *instanceBackend) GoalOp(ctx context.Context, peerID int64, op string) error {
	return nil
}
func (b *instanceBackend) SteerText(ctx context.Context, message string, peerID int64) error {
	return nil
}
func (b *instanceBackend) Abort(peerID int64)                                  {}
func (b *instanceBackend) AbortAll()                                           {}
func (b *instanceBackend) IsStreaming(peerID int64) bool                       { return false }
func (b *instanceBackend) WorkingDir(peerID int64) string                      { return "" }
func (b *instanceBackend) SetThinkingCallback(func(int64, string) error)       {}
func (b *instanceBackend) CloseAll()                                           {}
func (b *instanceBackend) SetRunAgentResultCallback(func(int64, string) error) {}
func (b *instanceBackend) RunAgent(ctx context.Context, agent, task string, peerID int64) error {
	return nil
}

func twoInstances() []Instance {
	return []Instance{
		{ID: 1, PeerID: 2000000002, ThinkingPeerID: 2000000003},
		{ID: 2, PeerID: 2000000004, ThinkingPeerID: 2000000005},
	}
}

func TestDispatchUpdateRoutesOnlyAgentChats(t *testing.T) {
	be := newInstanceBackend()
	h := NewBotHandler(nil, be, nil, 0, 0, "", nil)
	h.SetInstances(twoInstances())

	h.dispatchUpdate(VKMessage{PeerID: 2000000004, FromID: 5156890, Text: "hello"}, nil)
	select {
	case call := <-be.messageCh:
		if call.peerID != 2000000004 || call.text != "hello" {
			t.Fatalf("message call = %+v, want peer 2000000004 text hello", call)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for message dispatch")
	}

	// Reasoning chats and unknown peers must not reach any agent session.
	h.dispatchUpdate(VKMessage{PeerID: 2000000005, FromID: 5156890, Text: "reasoning"}, nil)
	h.dispatchUpdate(VKMessage{PeerID: 999999999, FromID: 5156890, Text: "unknown"}, nil)
	select {
	case call := <-be.messageCh:
		t.Fatalf("unexpected dispatch to peer %d: %q", call.peerID, call.text)
	case <-time.After(150 * time.Millisecond):
	}
}

func TestWidgetMessageRoutesByInstancePrefix(t *testing.T) {
	var mu sync.Mutex
	var sentPeers []int64
	var sentTexts []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "messages.send") {
			t.Errorf("unexpected method %q", r.URL.Path)
			return
		}
		r.ParseForm()
		mu.Lock()
		sentPeers = append(sentPeers, parseID(r.Form.Get("peer_id")))
		sentTexts = append(sentTexts, r.Form.Get("message"))
		mu.Unlock()
		fmt.Fprint(w, `{"response":123}`)
	}))
	defer srv.Close()

	c := NewBotClient("test-token")
	c.baseURL = srv.URL + "/"
	be := newInstanceBackend()
	h := NewBotHandler(c, be, nil, 0, 0, "", nil)
	h.SetInstances(twoInstances())

	h.handleWidgetMessage(VKMessage{
		PeerID: 2000000001,
		FromID: 5156890,
		Text:   `{"i":"w2-abcd","t":"q","q":"q1","d":{"method":"get"}}`,
	})
	select {
	case call := <-be.widgetCh:
		if call.peerID != 2000000004 {
			t.Fatalf("widget call peer = %d, want 2000000004", call.peerID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for widget call")
	}

	h.handleWidgetMessage(VKMessage{
		PeerID: 2000000001,
		FromID: 5156890,
		Text:   `{"i":"w1-ef01","t":"q","q":"q2","d":{}}`,
	})
	select {
	case call := <-be.widgetCh:
		if call.peerID != 2000000002 {
			t.Fatalf("widget call peer = %d, want 2000000002", call.peerID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for second widget call")
	}

	// Unknown instance prefix must be ignored.
	h.handleWidgetMessage(VKMessage{
		PeerID: 2000000001,
		FromID: 5156890,
		Text:   `{"i":"w9-zzzz","t":"q","q":"q3","d":{}}`,
	})
	select {
	case call := <-be.widgetCh:
		t.Fatalf("unexpected widget call for unknown instance: %+v", call)
	case <-time.After(150 * time.Millisecond):
	}

	mu.Lock()
	defer mu.Unlock()
	if len(sentPeers) != 2 {
		t.Fatalf("sent messages = %d, want 2", len(sentPeers))
	}
	for i, peerID := range sentPeers {
		if peerID != 2000000001 {
			t.Errorf("answer %d sent to peer %d, want service chat 2000000001", i, peerID)
		}
		if !strings.Contains(sentTexts[i], `"t":"a"`) {
			t.Errorf("answer %d = %q, want widget answer", i, sentTexts[i])
		}
	}
}
