package vk

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// pinTestBackend tracks the active session alias so the handler's pinning
// decisions follow /clear, /n, /new, /switch and /del.
type pinTestBackend struct {
	namedSessionsStub
	mu     sync.Mutex
	active string
}

func (b *pinTestBackend) EnsureSession(peerID int64) {}
func (b *pinTestBackend) ProcessMessage(ctx context.Context, message string, peerID int64) (string, error) {
	return "", nil
}
func (b *pinTestBackend) ResetSession(ctx context.Context, peerID int64, workdir string) error {
	return nil
}
func (b *pinTestBackend) NewSessionNamed(ctx context.Context, peerID int64, alias, workdir string) error {
	b.mu.Lock()
	b.active = alias
	b.mu.Unlock()
	return nil
}
func (b *pinTestBackend) SwitchSession(ctx context.Context, peerID int64, alias string) error {
	b.mu.Lock()
	b.active = normalizeSessionAlias(alias)
	b.mu.Unlock()
	return nil
}
func (b *pinTestBackend) DeleteSession(ctx context.Context, peerID int64, alias string) error {
	b.mu.Lock()
	if b.active == normalizeSessionAlias(alias) {
		b.active = ""
	}
	b.mu.Unlock()
	return nil
}
func (b *pinTestBackend) ListSessionAliases(peerID int64) ([]string, string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return []string{""}, b.active, nil
}
func (b *pinTestBackend) ListSessions(peerID int64) (string, error) { return "", nil }
func (b *pinTestBackend) Status(ctx context.Context, peerID int64) (string, error) {
	return "", nil
}
func (b *pinTestBackend) Models(ctx context.Context, peerID int64) ([]ModelRef, string, error) {
	return nil, "", nil
}
func (b *pinTestBackend) SetModel(ctx context.Context, peerID int64, ref string) error { return nil }
func (b *pinTestBackend) SetGoal(ctx context.Context, peerID int64, objective string) error {
	return nil
}
func (b *pinTestBackend) GoalOp(ctx context.Context, peerID int64, op string) error {
	return nil
}
func (b *pinTestBackend) SteerText(ctx context.Context, message string, peerID int64) error {
	return nil
}
func (b *pinTestBackend) Abort(peerID int64)                                  {}
func (b *pinTestBackend) AbortAll()                                           {}
func (b *pinTestBackend) IsStreaming(peerID int64) bool                       { return false }
func (b *pinTestBackend) WorkingDir(peerID int64) string                      { return "" }
func (b *pinTestBackend) SetThinkingCallback(func(int64, string) error)       {}
func (b *pinTestBackend) CloseAll()                                           {}
func (b *pinTestBackend) SetRunAgentResultCallback(func(int64, string) error) {}
func (b *pinTestBackend) RunAgent(ctx context.Context, agent, task string, peerID int64) error {
	return nil
}

type pinCall struct {
	peerID int64
	cmid   int64
}

type pinStub struct {
	mu     sync.Mutex
	pins   []pinCall
	unpins []int64
}

func newPinStub(t *testing.T) (*pinStub, *BotClient) {
	t.Helper()
	s := &pinStub{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		s.mu.Lock()
		defer s.mu.Unlock()
		switch {
		case r.URL.Path == "/messages.pin":
			s.pins = append(s.pins, pinCall{
				peerID: parseID(r.Form.Get("peer_id")),
				cmid:   parseID(r.Form.Get("conversation_message_id")),
			})
			fmt.Fprint(w, `{"response":1}`)
		case r.URL.Path == "/messages.unpin":
			s.unpins = append(s.unpins, parseID(r.Form.Get("peer_id")))
			fmt.Fprint(w, `{"response":1}`)
		default:
			fmt.Fprint(w, `{"response":1}`)
		}
	}))
	t.Cleanup(srv.Close)
	c := NewBotClient("test-token")
	c.baseURL = srv.URL + "/"
	return s, c
}

func (s *pinStub) pinLog() []pinCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]pinCall(nil), s.pins...)
}

func (s *pinStub) unpinLog() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.unpins...)
}

func TestPinFirstMessageOfSession(t *testing.T) {
	stub, client := newPinStub(t)
	be := &pinTestBackend{}
	h := NewBotHandler(client, be, nil, 0, 0, "", nil)

	h.ProcessMessageFrom("сделай задачу", 2001, 11)
	h.ProcessMessageFrom("уточнение по задаче", 2001, 12)

	if pins := stub.pinLog(); len(pins) != 1 || pins[0].cmid != 11 || pins[0].peerID != 2001 {
		t.Fatalf("expected exactly one pin of cmid 11 in peer 2001, got %v", pins)
	}
	if unpins := stub.unpinLog(); len(unpins) != 0 {
		t.Fatalf("unexpected unpins: %v", unpins)
	}

	// A session reset unpins and forgets the task message; the next message
	// of the fresh session becomes the new pin.
	h.ProcessMessage("/clear", 2001)
	if unpins := stub.unpinLog(); len(unpins) != 1 || unpins[0] != 2001 {
		t.Fatalf("expected one unpin for peer 2001 after /clear, got %v", unpins)
	}
	h.ProcessMessageFrom("новая задача", 2001, 13)
	if pins := stub.pinLog(); len(pins) != 2 || pins[1].cmid != 13 {
		t.Fatalf("expected new pin of cmid 13 after /clear, got %v", pins)
	}
}

func TestGoalPinsCurrentMessageAndDropUnpins(t *testing.T) {
	stub, client := newPinStub(t)
	be := &pinTestBackend{}
	h := NewBotHandler(client, be, nil, 0, 0, "", nil)

	h.ProcessMessageFrom("первая задача", 2001, 11)
	h.ProcessMessageFrom("/goal ship the release", 2001, 12)
	if pins := stub.pinLog(); len(pins) != 2 || pins[1].cmid != 12 {
		t.Fatalf("expected /goal message cmid 12 pinned, got %v", pins)
	}

	h.ProcessMessageFrom("/goal pause", 2001, 13)
	if unpins := stub.unpinLog(); len(unpins) != 0 {
		t.Fatalf("pause must not unpin, got %v", unpins)
	}

	h.ProcessMessageFrom("/goal drop", 2001, 14)
	if unpins := stub.unpinLog(); len(unpins) != 1 || unpins[0] != 2001 {
		t.Fatalf("expected one unpin after /goal drop, got %v", unpins)
	}
}

func TestUnpinOnNewsessionAndNewNamedSession(t *testing.T) {
	stub, client := newPinStub(t)
	be := &pinTestBackend{}
	h := NewBotHandler(client, be, nil, 0, 0, "/tmp", nil)

	h.ProcessMessageFrom("задача в default", 2001, 11)
	h.ProcessMessage("/n /tmp", 2001)
	if unpins := stub.unpinLog(); len(unpins) != 1 {
		t.Fatalf("/n must unpin the task message, unpins=%v", unpins)
	}
	h.ProcessMessageFrom("задача после /n", 2001, 12)
	if pins := stub.pinLog(); len(pins) != 2 || pins[1].cmid != 12 {
		t.Fatalf("message after /n must be pinned, pins=%v", pins)
	}

	h.ProcessMessage("/new proj /tmp", 2001)
	if unpins := stub.unpinLog(); len(unpins) != 2 {
		t.Fatalf("/new must unpin the previous session's message, unpins=%v", stub.unpinLog())
	}
	h.ProcessMessageFrom("задача в proj", 2001, 13)
	if pins := stub.pinLog(); len(pins) != 3 || pins[2].cmid != 13 {
		t.Fatalf("first message of the new named session must be pinned, pins=%v", pins)
	}
}

func TestSwitchSessionMovesPin(t *testing.T) {
	stub, client := newPinStub(t)
	be := &pinTestBackend{}
	h := NewBotHandler(client, be, nil, 0, 0, "/tmp", nil)

	h.ProcessMessageFrom("задача в default", 2001, 11)
	h.ProcessMessage("/new proj /tmp", 2001)
	h.ProcessMessageFrom("задача в proj", 2001, 21)

	// Switching back to default re-pins default's remembered task message.
	h.ProcessMessage("/switch default", 2001)
	pins := stub.pinLog()
	if len(pins) != 3 || pins[2].cmid != 11 {
		t.Fatalf("/switch default must re-pin default's task message (11), pins=%v", pins)
	}
	// Switching to proj re-pins its message.
	h.ProcessMessage("/switch proj", 2001)
	pins = stub.pinLog()
	if len(pins) != 4 || pins[3].cmid != 21 {
		t.Fatalf("/switch proj must re-pin proj's task message (21), pins=%v", pins)
	}
	// The default session's message stays remembered for the next switch.
	h.ProcessMessage("/switch default", 2001)
	pins = stub.pinLog()
	if len(pins) != 5 || pins[4].cmid != 11 {
		t.Fatalf("default's task message must survive switches, pins=%v", pins)
	}
}

func TestDeleteSessionDropsPin(t *testing.T) {
	stub, client := newPinStub(t)
	be := &pinTestBackend{}
	h := NewBotHandler(client, be, nil, 0, 0, "/tmp", nil)

	h.ProcessMessageFrom("задача в default", 2001, 11)
	h.ProcessMessage("/del default", 2001)
	if unpins := stub.unpinLog(); len(unpins) != 1 {
		t.Fatalf("deleting the active session must unpin, unpins=%v", unpins)
	}
	h.ProcessMessageFrom("новая задача", 2001, 12)
	if pins := stub.pinLog(); len(pins) != 2 || pins[1].cmid != 12 {
		t.Fatalf("after deleting the session the next message is pinned again, pins=%v", pins)
	}
}

func TestPinStatePersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	stub, client := newPinStub(t)
	be := &pinTestBackend{}

	h1 := NewBotHandler(client, be, nil, 0, 0, "", nil)
	h1.SetStateDir(dir)
	h1.ProcessMessageFrom("задача", 2001, 11)

	// A fresh handler (gateway restart) loading the same state dir must not
	// pin the session's next message again.
	h2 := NewBotHandler(client, be, nil, 0, 0, "", nil)
	h2.SetStateDir(dir)
	h2.ProcessMessageFrom("уточнение", 2001, 12)

	if pins := stub.pinLog(); len(pins) != 1 || pins[0].cmid != 11 {
		t.Fatalf("restart must not re-pin, pins=%v", pins)
	}
}
