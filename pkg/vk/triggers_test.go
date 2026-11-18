package vk

import (
	"strings"
	"testing"
)

func TestTriggerRunsAndReportsReady(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 0, 0, "", []Trigger{
		{Name: "echo", Desc: "smoke", Start: "touch /tmp/marker-trig", Status: "test -f /tmp/marker-trig", Timeout: "2s"},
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
