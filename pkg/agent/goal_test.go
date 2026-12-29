package agent

import (
	"context"
	"testing"
	"time"
)

func TestSetGoalCreatesGoalAndFallsBackToObjectivePrompt(t *testing.T) {
	oldTimeout := goalStartTimeout
	goalStartTimeout = 30 * time.Millisecond
	defer func() { goalStartTimeout = oldTimeout }()

	s := newTestSession(t, 33)
	w := attachFakeProcess(t, s)

	if err := s.bridge.SetGoal(context.Background(), 33, "  ship the release  "); err != nil {
		t.Fatal(err)
	}
	if len(w.requests) < 2 {
		t.Fatalf("expected goal + prompt requests, got %d", len(w.requests))
	}
	goalReq := w.requests[0]
	if goalReq["type"] != "goal" || goalReq["op"] != "create" || goalReq["objective"] != "ship the release" {
		t.Fatalf("goal request = %v", goalReq)
	}
	promptReq := w.requests[len(w.requests)-1]
	if promptReq["type"] != "prompt" || promptReq["message"] != "ship the release" {
		t.Fatalf("fallback prompt request = %v", promptReq)
	}
}

func TestSetGoalDropsPausedGoalBeforeCreate(t *testing.T) {
	oldTimeout := goalStartTimeout
	goalStartTimeout = 30 * time.Millisecond
	defer func() { goalStartTimeout = oldTimeout }()

	s := newTestSession(t, 35)
	w := attachFakeProcess(t, s)
	s.mu.Lock()
	s.goalStatus = "paused"
	s.mu.Unlock()

	if err := s.bridge.SetGoal(context.Background(), 35, "new goal"); err != nil {
		t.Fatal(err)
	}
	if len(w.requests) < 2 || w.requests[0]["op"] != "drop" || w.requests[1]["op"] != "create" {
		t.Fatalf("expected drop then create, got %v", w.requests)
	}
}

func TestSetGoalUsesAutonomousContinuationWhenItStarts(t *testing.T) {
	s := newTestSession(t, 34)
	w := attachFakeProcess(t, s)

	// Simulate oh-my-pi scheduling the first goal continuation turn itself
	// while SetGoal is waiting for it.
	done := make(chan error, 1)
	go func() {
		done <- s.bridge.SetGoal(context.Background(), 34, "ship it")
	}()
	deadline := time.After(2 * time.Second)
	for {
		s.mu.Lock()
		ch := s.goalStartCh
		s.mu.Unlock()
		if ch != nil {
			break
		}
		select {
		case <-deadline:
			t.Fatal("SetGoal never armed goalStartCh")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	s.bridge.handleAgentStart(s)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(w.requests) != 1 || w.requests[0]["type"] != "goal" {
		t.Fatalf("autonomous goal must not send an extra prompt, got %v", w.requests)
	}
	s.mu.Lock()
	goalRun, background, active := s.goalRun, s.backgroundTurn, s.turnActive
	s.mu.Unlock()
	if !goalRun || !background || !active {
		t.Fatalf("goal run state = goalRun:%v background:%v active:%v, want all true", goalRun, background, active)
	}
}

func TestGoalOpResumeStartsBackgroundGoalRun(t *testing.T) {
	s := newTestSession(t, 37)
	w := attachFakeProcess(t, s)

	done := make(chan error, 1)
	go func() {
		done <- s.bridge.GoalOp(context.Background(), 37, "resume")
	}()
	deadline := time.After(2 * time.Second)
	for {
		s.mu.Lock()
		ch := s.goalStartCh
		s.mu.Unlock()
		if ch != nil {
			break
		}
		select {
		case <-deadline:
			t.Fatal("GoalOp(resume) never armed goalStartCh")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	s.bridge.handleAgentStart(s)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(w.requests) != 1 {
		t.Fatalf("requests = %v, want one goal resume", w.requests)
	}
	if w.requests[0]["type"] != "goal" || w.requests[0]["op"] != "resume" {
		t.Fatalf("goal request = %v", w.requests[0])
	}
	s.mu.Lock()
	goalRun, background, active := s.goalRun, s.backgroundTurn, s.turnActive
	s.mu.Unlock()
	if !goalRun || !background || !active {
		t.Fatalf("resumed goal run state = goalRun:%v background:%v active:%v, want all true", goalRun, background, active)
	}
}

func TestGoalContinuationKeepsTurnOpenUntilGoalCompletes(t *testing.T) {
	s := newTestSession(t, 35)
	b := s.bridge
	var delivered []string
	b.SetTextCallback(func(peerID int64, text string) error {
		delivered = append(delivered, text)
		return nil
	})
	s.mu.Lock()
	s.turnActive = true
	s.backgroundTurn = true
	s.goalRun = true
	s.goalStatus = "active"
	s.turnText.WriteString("segment one")
	s.mu.Unlock()

	b.handleAgentEnd(s, map[string]interface{}{})
	if len(delivered) != 1 || delivered[0] != "segment one" {
		t.Fatalf("segment text delivered = %#v", delivered)
	}
	s.mu.Lock()
	if !s.turnActive || !s.goalRun {
		s.mu.Unlock()
		t.Fatal("goal continuation turn must stay open while the goal is active")
	}
	s.mu.Unlock()

	b.handleGoalUpdated(s, map[string]interface{}{
		"goal": map[string]interface{}{"status": "complete"},
	})
	s.mu.Lock()
	s.turnText.WriteString("goal done")
	s.mu.Unlock()
	b.handleAgentEnd(s, map[string]interface{}{})

	if len(delivered) != 2 || delivered[1] != "goal done" {
		t.Fatalf("final text delivered = %#v", delivered)
	}
	s.mu.Lock()
	if s.turnActive || s.goalRun || s.backgroundTurn {
		s.mu.Unlock()
		t.Fatal("goal run did not finalize after completion")
	}
	s.mu.Unlock()
	select {
	case res := <-s.turnDone:
		t.Fatalf("background goal turn left a result in turnDone: %+v", res)
	default:
	}
}

func TestGoalSessionSettledFinalizesBackgroundTurn(t *testing.T) {
	s := newTestSession(t, 36)
	s.mu.Lock()
	s.turnActive = true
	s.backgroundTurn = true
	s.goalRun = true
	s.goalStatus = "active"
	s.mu.Unlock()

	s.bridge.handleSessionSettled(s)

	s.mu.Lock()
	if s.turnActive || s.goalRun || s.backgroundTurn {
		s.mu.Unlock()
		t.Fatal("session_settled did not finalize the goal run")
	}
	s.mu.Unlock()
}
