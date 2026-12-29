package agent

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
)

// fakeRPCWriter answers RPC commands synchronously through the process's
// pending-response channel. It exercises the real request path without a
// coprocess: response registration must happen before write (see request's
// ordering), otherwise the immediate answer below would be dropped.
type fakeRPCWriter struct {
	p        *process
	t        *testing.T
	calls    []string
	requests []map[string]interface{}
	data     map[string]string
}

func (w *fakeRPCWriter) Close() error { return nil }

func (w *fakeRPCWriter) Write(data []byte) (int, error) {
	var req map[string]interface{}
	if err := json.Unmarshal(data, &req); err != nil {
		return 0, err
	}
	id, _ := req["id"].(string)
	cmd, _ := req["type"].(string)
	w.calls = append(w.calls, cmd)
	w.requests = append(w.requests, req)
	resp := rpcResponse{ID: id, Command: cmd, Success: true}
	if raw, ok := w.data[cmd]; ok {
		resp.Data = []byte(raw)
	}
	w.p.pendingMu.Lock()
	ch, ok := w.p.pending[id]
	w.p.pendingMu.Unlock()
	if !ok {
		w.t.Errorf("%s response has no pending channel", cmd)
		return len(data), nil
	}
	ch <- resp
	return len(data), nil
}

func newFakeProcess(t *testing.T, peerID int64) (*process, *fakeRPCWriter) {
	t.Helper()
	p := newProcess(peerID, nil)
	p.readyFlag.Store(true)
	close(p.readyCh)
	w := &fakeRPCWriter{
		p: p,
		t: t,
		data: map[string]string{
			"get_available_models": `{"models":[{"provider":"maya","id":"qwen"},{"provider":"openai","id":"gpt"}]}`,
			"get_state":            `{"model":{"provider":"maya","id":"qwen"}}`,
		},
	}
	p.stdin = w
	return p, w
}

func attachFakeProcess(t *testing.T, s *peerSession) *fakeRPCWriter {
	t.Helper()
	p, w := newFakeProcess(t, s.peerID)
	s.mu.Lock()
	s.proc = p
	s.mu.Unlock()
	return w
}

func TestModelsWaitsForReadyAndReturnsList(t *testing.T) {
	s := newTestSession(t, 31)
	attachFakeProcess(t, s)

	models, current, err := s.bridge.Models(context.Background(), 31)
	if err != nil {
		t.Fatal(err)
	}
	if current != "maya/qwen" {
		t.Fatalf("current = %q, want maya/qwen", current)
	}
	if len(models) != 2 || models[0].String() != "maya/qwen" || models[1].String() != "openai/gpt" {
		t.Fatalf("models = %v", models)
	}
}

func TestSetModelPersistsSelection(t *testing.T) {
	s := newTestSession(t, 32)
	dir := t.TempDir()
	s.bridge.SetStateDir(dir)
	w := attachFakeProcess(t, s)

	if err := s.bridge.SetModel(context.Background(), 32, "maya/qwen"); err != nil {
		t.Fatal(err)
	}
	if len(w.calls) == 0 || w.calls[len(w.calls)-1] != "set_model" {
		t.Fatalf("set_model not sent: %v", w.calls)
	}
	s.mu.Lock()
	got := s.model
	s.mu.Unlock()
	if got != "maya/qwen" {
		t.Fatalf("live model = %q, want maya/qwen", got)
	}
	st := readStateFile(t, filepath.Join(dir, "agent-state.json"))
	if st.Model != "maya/qwen" {
		t.Fatalf("persisted model = %q, want maya/qwen", st.Model)
	}

	// The override is re-applied on the next spawn: this is the /clear and
	// gateway-restart path.
	s.mu.Lock()
	s.proc = nil
	s.mu.Unlock()
	p, restoreWriter := newFakeProcess(t, 32)
	s.bridge.applyStoredModel(s, p)
	if len(restoreWriter.calls) != 1 || restoreWriter.calls[0] != "set_model" {
		t.Fatalf("restore calls = %v, want [set_model]", restoreWriter.calls)
	}
}
