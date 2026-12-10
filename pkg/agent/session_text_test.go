package agent

import (
	"strings"
	"testing"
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
