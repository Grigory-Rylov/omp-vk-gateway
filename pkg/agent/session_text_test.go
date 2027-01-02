package agent

import (
	"strings"
	"testing"
	"time"
)

func TestNonTextAssistantMessageKeepsLastFinalText(t *testing.T) {
	b := &Bridge{}
	s := &peerSession{turnActive: true}
	s.turnText.WriteString("финальный ответ")
	s.turnThinking.WriteString("рассуждение")

	assistant := func(content ...interface{}) map[string]interface{} {
		return map[string]interface{}{"message": map[string]interface{}{
			"role":    "assistant",
			"content": content,
		}}
	}
	thinking := map[string]interface{}{"type": "thinking", "thinking": "ещё рассуждение"}
	toolCall := map[string]interface{}{"type": "toolCall", "name": "bash"}

	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(thinking, toolCall))
	if got := s.turnText.String(); got != "финальный ответ" {
		t.Fatalf("non-text assistant message erased final text: %q", got)
	}

	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "text", "text": "новый ответ"}))
	if got := s.turnText.String(); got != "новый ответ" {
		t.Fatalf("text assistant message did not replace final text: %q", got)
	}
}

func TestTextDeltaFallbackDoesNotMixCompletedMessages(t *testing.T) {
	b := &Bridge{}
	s := &peerSession{turnActive: true}
	b.handleMessageStart(s, map[string]interface{}{"message": map[string]interface{}{"role": "assistant"}})
	b.handleMessageUpdate(s, map[string]interface{}{"assistantMessageEvent": map[string]interface{}{"type": "text_delta", "delta": "partial"}})
	if got := s.turnStreamText.String(); got != "partial" {
		t.Fatalf("stream text fallback = %q", got)
	}
	b.handleMessageStart(s, map[string]interface{}{"message": map[string]interface{}{"role": "assistant"}})
	if got := s.turnStreamText.String(); got != "" {
		t.Fatalf("stream text not reset on new assistant message: %q", got)
	}
}

func TestCompletedAssistantTextIsDeliveredImmediately(t *testing.T) {
	b := &Bridge{}
	var delivered []string
	b.SetTextCallback(func(peerID int64, text string) error {
		delivered = append(delivered, text)
		return nil
	})
	s := &peerSession{turnActive: true, peerID: 2000000001}
	assistant := func(content ...interface{}) map[string]interface{} {
		return map[string]interface{}{"message": map[string]interface{}{
			"role":    "assistant",
			"content": content,
		}}
	}

	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "text", "text": "первый ответ"}))
	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "thinking", "thinking": "рассуждение"}))
	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "text", "text": "второй ответ"}))

	if len(delivered) != 2 || delivered[0] != "первый ответ" || delivered[1] != "второй ответ" {
		t.Fatalf("delivered text messages = %#v", delivered)
	}
	if got := s.lastSentText; got != "второй ответ" {
		t.Fatalf("lastSentText = %q", got)
	}
}

func TestSteeredAssistantTextIsDeliveredEvenWithToolCall(t *testing.T) {
	b := &Bridge{}
	var delivered []string
	b.SetTextCallback(func(peerID int64, text string) error {
		delivered = append(delivered, text)
		return nil
	})
	s := &peerSession{turnActive: true, peerID: 2000000001}
	assistant := func(content ...interface{}) map[string]interface{} {
		return map[string]interface{}{"message": map[string]interface{}{
			"role":    "assistant",
			"content": content,
		}}
	}
	toolCall := map[string]interface{}{"type": "toolCall", "name": "bash"}

	s.steerPending = true
	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "text", "text": "2 + 2 = 4"}, toolCall))
	if len(delivered) != 1 || delivered[0] != "2 + 2 = 4" {
		t.Fatalf("steered reply not delivered: %#v", delivered)
	}
	if s.steerPending {
		t.Fatalf("steerPending not cleared after delivery")
	}

	// The steer flag is consumed: a later intermediate narration stays hidden.
	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "text", "text": "проверяю логи"}, toolCall))
	if len(delivered) != 1 {
		t.Fatalf("intermediate narration leaked after steer reply: %#v", delivered)
	}
}

func TestIntermediateAssistantTextIsNotDelivered(t *testing.T) {
	b := &Bridge{}
	var delivered []string
	b.SetTextCallback(func(peerID int64, text string) error {
		delivered = append(delivered, text)
		return nil
	})
	s := &peerSession{turnActive: true, peerID: 2000000001}
	assistant := func(content ...interface{}) map[string]interface{} {
		return map[string]interface{}{"message": map[string]interface{}{
			"role":    "assistant",
			"content": content,
		}}
	}
	toolCall := map[string]interface{}{"type": "toolCall", "name": "bash"}

	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "text", "text": "осматриваю репозиторий"}, toolCall))
	if len(delivered) != 0 {
		t.Fatalf("intermediate narration delivered: %#v", delivered)
	}

	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(map[string]interface{}{"type": "text", "text": "итоговый ответ"}))
	if len(delivered) != 1 || delivered[0] != "итоговый ответ" {
		t.Fatalf("final text delivered = %#v", delivered)
	}
}

func TestThinkingOnlyTurnDoesNotSendReasoning(t *testing.T) {
	b := &Bridge{}
	s := &peerSession{
		bridge:     b,
		turnActive: true,
		peerID:     2000000001,
		turnDone:   make(chan turnResult, 1),
	}
	assistant := func(content ...interface{}) map[string]interface{} {
		return map[string]interface{}{"message": map[string]interface{}{
			"role":    "assistant",
			"content": content,
		}}
	}
	thinking := map[string]interface{}{"type": "thinking", "thinking": "секретное рассуждение"}

	b.handleMessageStart(s, assistant())
	b.handleMessageEnd(s, assistant(thinking))
	b.handleAgentEnd(s, map[string]interface{}{})

	res := <-s.turnDone
	if strings.Contains(res.text, "секретное рассуждение") {
		t.Fatalf("turn result leaked thinking: %q", res.text)
	}
	if res.text != "✅ Готово" {
		t.Fatalf("turn result = %q, want completion placeholder", res.text)
	}
}

func TestErrorTurnReportsModelError(t *testing.T) {
	b := &Bridge{}
	s := &peerSession{
		bridge:     b,
		turnActive: true,
		peerID:     2000000001,
		turnDone:   make(chan turnResult, 1),
	}
	assistant := map[string]interface{}{"message": map[string]interface{}{
		"role":        "assistant",
		"content":     []interface{}{},
		"stopReason":  "error",
		"errorStatus": float64(400),
		"errorMessage": "400 400 prompt and output exceed capacity minus 16 reserved tokens\n" +
			"raw-http-request=/home/x/http-400.json",
	}}

	b.handleMessageStart(s, assistant)
	b.handleMessageEnd(s, assistant)
	b.handleAgentEnd(s, map[string]interface{}{})

	res := <-s.turnDone
	want := "✘ Ошибка модели: prompt and output exceed capacity minus 16 reserved tokens"
	if res.text != want {
		t.Fatalf("turn result = %q, want %q", res.text, want)
	}
	if s.turnError != "" {
		t.Fatalf("turnError not cleared after turn: %q", s.turnError)
	}
}

func TestErrorWithTextKeepsText(t *testing.T) {
	b := &Bridge{}
	var delivered []string
	b.SetTextCallback(func(peerID int64, text string) error {
		delivered = append(delivered, text)
		return nil
	})
	s := &peerSession{
		bridge:     b,
		turnActive: true,
		peerID:     2000000001,
		turnDone:   make(chan turnResult, 1),
	}
	b.handleMessageStart(s, map[string]interface{}{"message": map[string]interface{}{"role": "assistant"}})
	b.handleMessageEnd(s, map[string]interface{}{"message": map[string]interface{}{
		"role": "assistant",
		"content": []interface{}{
			map[string]interface{}{"type": "text", "text": "частичный ответ"},
		},
		"stopReason":   "error",
		"errorStatus":  float64(500),
		"errorMessage": "500 внутренняя ошибка",
	}})
	b.handleAgentEnd(s, map[string]interface{}{})

	if len(delivered) != 1 || delivered[0] != "частичный ответ" {
		t.Fatalf("delivered = %#v, want partial text", delivered)
	}
	res := <-s.turnDone
	if res.text != "" {
		t.Fatalf("turn result = %q, want empty (text already delivered)", res.text)
	}
}

func TestTransientModelErrorRetriesInsteadOfSettling(t *testing.T) {
	b := &Bridge{}
	s := &peerSession{
		bridge:     b,
		turnActive: true,
		peerID:     2000000001,
		turnDone:   make(chan turnResult, 1),
		lastPrompt: "do the thing",
	}
	assistant := map[string]interface{}{"message": map[string]interface{}{
		"role":        "assistant",
		"content":     []interface{}{},
		"stopReason":  "error",
		"errorStatus": float64(0),
		"errorMessage": "Retry budget exhausted after 10 retries: Couldn't connect to 192.168.1.213:8888 " +
			"(connection refused). Check that the server is running and reachable.",
	}}

	b.handleMessageStart(s, assistant)
	b.handleMessageEnd(s, assistant)
	b.handleAgentEnd(s, map[string]interface{}{})

	select {
	case res := <-s.turnDone:
		t.Fatalf("turn settled on a transient model error: %+v", res)
	default:
	}
	if s.modelRetries != 1 {
		t.Fatalf("modelRetries = %d, want 1", s.modelRetries)
	}
	if !s.turnActive {
		t.Fatalf("turn closed on a transient model error")
	}
}

func TestTransientModelErrorClassification(t *testing.T) {
	transient := []string{
		"Couldn't connect to 192.168.1.213:8888 (connection refused). Check that the server is running and reachable.",
		"Retry budget exhausted after 10 retries: Couldn't connect to 192.168.1.213:8888 (connection refused).",
		"fetch failed",
		"OpenAI completions stream closed before a finish_reason was received",
		"503 Service Unavailable",
	}
	for _, msg := range transient {
		if !isTransientModelError(msg) {
			t.Fatalf("isTransientModelError(%q) = false, want true", msg)
		}
	}
	permanent := []string{
		"prompt and output exceed capacity minus 16 reserved tokens",
		"400 invalid request",
		"unknown model",
	}
	for _, msg := range permanent {
		if isTransientModelError(msg) {
			t.Fatalf("isTransientModelError(%q) = true, want false", msg)
		}
	}
}

func TestModelRetryDelayBackoff(t *testing.T) {
	want := []time.Duration{5 * time.Second, 10 * time.Second, 20 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, w := range want {
		if got := modelRetryDelay(i + 1); got != w {
			t.Fatalf("modelRetryDelay(%d) = %s, want %s", i+1, got, w)
		}
	}
}
