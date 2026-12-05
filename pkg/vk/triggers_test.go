package vk

import (
	"strings"
	"testing"
	"time"
)

func TestTriggerRunsAndReportsReady(t *testing.T) {
	marker := t.TempDir() + "/marker"
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{
		{Name: "echo", Desc: "smoke", Start: "touch " + marker, Status: "test -f " + marker, Timeout: "2s"},
	})
	if got := h.ProcessMessage("/echo", 1); !strings.Contains(got, "Запускаю smoke") {
		t.Fatalf("unexpected reply: %q", got)
	}
}

func TestTriggerAlreadyActive(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{
		{Name: "up", Desc: "smoke", Start: "exit 1", Status: "true", Timeout: "2s"},
	})
	got := h.ProcessMessage("/up", 1)
	if !strings.Contains(got, "уже активно") {
		t.Fatalf("unexpected reply: %q", got)
	}
}

func TestTriggerUnknownCommandIgnored(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{{Name: "up"}})
	if got := h.ProcessMessage("/nope", 1); !strings.Contains(got, "Неизвестная команда") {
		t.Fatalf("unexpected reply: %q", got)
	}
}

func TestTriggerOutputModeCapturesStdout(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{{
		Name: "bench", Desc: "smoke", Reply: "output", Timeout: "5s",
		Start: "printf 'prefill 1234.5 tok/s\\nTTFT 17.1s\\n'",
	}})
	tg, ok := h.triggerByName("bench")
	if !ok {
		t.Fatal("trigger dropped by sanitizeTriggers")
	}
	got := h.executeTriggerOutput(tg)
	for _, want := range []string{"prefill 1234.5 tok/s", "TTFT 17.1s"} {
		if !strings.Contains(got, want) {
			t.Fatalf("reply %q missing %q", got, want)
		}
	}
	if !strings.Contains(got, "smoke") {
		t.Fatalf("reply %q missing desc", got)
	}
}

func TestTriggerOutputModeReportsStderrOnFailure(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{{
		Name: "fail", Desc: "smoke", Reply: "output", Timeout: "5s",
		Start: "echo 'connection refused' >&2; exit 3",
	}})
	tg, _ := h.triggerByName("fail")
	got := h.executeTriggerOutput(tg)
	if !strings.Contains(got, "connection refused") || !strings.Contains(got, "ошибка") {
		t.Fatalf("unexpected reply: %q", got)
	}
}

func TestTriggerOutputModeAcksAndRunsOnce(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{{
		Name: "slow", Desc: "smoke", Reply: "output", Timeout: "5s", Start: "sleep 5",
	}})
	if got := h.ProcessMessage("/slow", 1); !strings.Contains(got, "пришлю вывод") {
		t.Fatalf("unexpected ack: %q", got)
	}
	if got := h.ProcessMessage("/slow", 1); !strings.Contains(got, "уже выполняется") {
		t.Fatalf("concurrent run not guarded: %q", got)
	}
	h.runningTriggers.Delete("slow")
}

func TestTriggerOutputModeTimeoutKillsProcessGroup(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{{
		Name: "hang", Desc: "smoke", Reply: "output", Timeout: "300ms", Start: "sleep 30",
	}})
	tg, _ := h.triggerByName("hang")
	start := time.Now()
	got := h.executeTriggerOutput(tg)
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("timeout took %s; child not killed", elapsed)
	}
	if !strings.Contains(got, "ошибка") {
		t.Fatalf("unexpected reply: %q", got)
	}
}
