package agent

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const tokenStatsFixture = `{"type":"session"}
{"type":"message","message":{"role":"user"}}
{"type":"message","message":{"role":"assistant","usage":{"input":100,"output":10,"cacheRead":30,"cacheWrite":4}}}
{"type":"message","message":{"role":"toolResult"}}
{"type":"model_usage","usage":{"input":5,"output":5,"cacheRead":0,"cacheWrite":0}}
{"type":"message","message":{"role":"assistant","usage":{"input":1`

func writeTokenStatsFixture(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "session.jsonl")
	if err := os.WriteFile(path, []byte(tokenStatsFixture), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestReadSessionTokenStats(t *testing.T) {
	stats, err := readSessionTokenStats(writeTokenStatsFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	want := sessionTokenStats{Input: 105, Output: 15, CacheRead: 30, CacheWrite: 4, Requests: 2}
	if stats != want {
		t.Fatalf("stats = %+v, want %+v", stats, want)
	}
}

func TestFormatSessionTokenStats(t *testing.T) {
	got := formatSessionTokenStats(sessionTokenStats{Input: 100, Output: 10, CacheRead: 30, CacheWrite: 4})
	want := "Токены сессии: входящие 100 · исходящие 10 · кеш 34 (чтение 30, запись 4)"
	if got != want {
		t.Fatalf("format = %q, want %q", got, want)
	}

	got = formatSessionTokenStats(sessionTokenStats{Input: 100, Output: 10, CacheRead: 30})
	if strings.Contains(got, "запись") {
		t.Fatalf("zero cache writes should not add a write split: %q", got)
	}
	if !strings.Contains(got, "кеш 30") {
		t.Fatalf("cache read not rendered: %q", got)
	}
}

func TestStatusIncludesSessionTokenStatsFromState(t *testing.T) {
	path := writeTokenStatsFixture(t)
	s := newTestSession(t, 51)
	s.mu.Lock()
	s.resumeSessionFile = path // no live process: persisted state is enough
	s.mu.Unlock()

	got, err := s.bridge.Status(context.Background(), 51)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "Токены сессии: входящие 105 · исходящие 15 · кеш 34 (чтение 30, запись 4)") {
		t.Fatalf("status missing session tokens:\n%s", got)
	}
}

func TestStatusIncludesSessionTokenStatsFromLiveState(t *testing.T) {
	path := writeTokenStatsFixture(t)
	s := newTestSession(t, 52)
	w := attachFakeProcess(t, s)
	w.data["get_state"] = fmt.Sprintf(`{"sessionFile":%q,"messageCount":3}`, path)

	got, err := s.bridge.Status(context.Background(), 52)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "Токены сессии: входящие 105 · исходящие 15 · кеш 34") {
		t.Fatalf("status missing live session tokens:\n%s", got)
	}
}
