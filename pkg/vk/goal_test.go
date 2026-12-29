package vk

import (
	"errors"
	"strings"
	"testing"
)

func TestGoalCommandSetsGoal(t *testing.T) {
	backend := &recordingBackend{}
	handler := NewBotHandler(nil, backend, nil, 0, 0, "", nil)

	reply := handler.ProcessMessage("/goal ship the release", 42)
	if !strings.Contains(reply, "Goal-режим включён") || !strings.Contains(reply, "ship the release") {
		t.Fatalf("unexpected reply: %q", reply)
	}
	if backend.goalObjective != "ship the release" {
		t.Fatalf("goal objective = %q, want %q", backend.goalObjective, "ship the release")
	}
	if len(backend.prompts) != 0 {
		t.Fatalf("goal turn must be started by the backend, got prompts %v", backend.prompts)
	}
}

func TestGoalCommandLifecycleSubcommands(t *testing.T) {
	for _, op := range []string{"resume", "pause", "drop"} {
		backend := &recordingBackend{}
		handler := NewBotHandler(nil, backend, nil, 0, 0, "", nil)
		reply := handler.ProcessMessage("/goal "+op, 42)
		if backend.goalOp != op {
			t.Fatalf("/goal %s: goalOp = %q, want %q (reply %q)", op, backend.goalOp, op, reply)
		}
		if backend.goalObjective != "" {
			t.Fatalf("/goal %s must not create a goal: %q", op, backend.goalObjective)
		}
	}
}

func TestGoalCommandSetStripsSubcommand(t *testing.T) {
	backend := &recordingBackend{}
	handler := NewBotHandler(nil, backend, nil, 0, 0, "", nil)
	if reply := handler.ProcessMessage("/goal set ship it", 42); !strings.Contains(reply, "ship it") {
		t.Fatalf("unexpected reply: %q", reply)
	}
	if backend.goalObjective != "ship it" {
		t.Fatalf("goal objective = %q, want %q", backend.goalObjective, "ship it")
	}
}

func TestGoalCommandRequiresObjective(t *testing.T) {
	backend := &recordingBackend{}
	handler := NewBotHandler(nil, backend, nil, 0, 0, "", nil)

	reply := handler.ProcessMessage("/goal", 42)
	if !strings.Contains(reply, "Укажите задачу") {
		t.Fatalf("unexpected reply: %q", reply)
	}
	if backend.goalObjective != "" || len(backend.prompts) != 0 {
		t.Fatalf("empty /goal must not touch the agent: goal=%q prompts=%v", backend.goalObjective, backend.prompts)
	}
}

func TestGoalCommandReportsBackendError(t *testing.T) {
	backend := &recordingBackend{err: errors.New("goal mode is disabled")}
	handler := NewBotHandler(nil, backend, nil, 0, 0, "", nil)

	reply := handler.ProcessMessage("/goal ship it", 42)
	if !strings.Contains(reply, "❌") || !strings.Contains(reply, "goal mode is disabled") {
		t.Fatalf("unexpected reply: %q", reply)
	}
	if len(backend.prompts) != 0 {
		t.Fatalf("failed goal must not launch a prompt: %v", backend.prompts)
	}
}

func TestGoalCommandRequiresExactCommandWord(t *testing.T) {
	backend := &recordingBackend{}
	handler := NewBotHandler(nil, backend, nil, 0, 0, "", nil)

	reply := handler.ProcessMessage("/goals ship it", 42)
	if !strings.Contains(reply, "Неизвестная команда") {
		t.Fatalf("unexpected reply: %q", reply)
	}
	if backend.goalObjective != "" || len(backend.prompts) != 0 {
		t.Fatalf("/goals must not set a goal: goal=%q prompts=%v", backend.goalObjective, backend.prompts)
	}
}
