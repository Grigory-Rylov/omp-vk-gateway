package vk

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// TestModelSwitchWithoutArgShowsList covers the documented /r no-argument
// behavior: it returns the available-model list and stages the model
// keyboard, rather than only a usage hint.
func TestModelSwitchWithoutArgShowsList(t *testing.T) {
	be := &recordingBackend{
		models:  []ModelRef{{Provider: "maya", ID: "qwen-flash"}, {Provider: "openai", ID: "gpt"}},
		current: "maya/qwen-flash",
	}
	h := NewBotHandler(nil, be, nil, 0, 0, "", nil)

	got := h.ProcessMessage("/r", 42)
	for _, want := range []string{"Доступные модели", "maya/qwen-flash", "openai/gpt", "Текущая: maya/qwen-flash"} {
		if !strings.Contains(got, want) {
			t.Fatalf("/r without argument = %q, missing %q", got, want)
		}
	}
	kb := h.popPendingKeyboard(42)
	if kb == nil {
		t.Fatal("/r without argument did not stage the model keyboard")
	}
	if _, ok := kb["buttons"]; !ok {
		t.Fatalf("keyboard %v has no buttons", kb)
	}
}

// TestModelsListKeyboardMarksCurrent checks the button builder marks the
// current model and carries a callable switch payload for every model.
func TestModelsListKeyboardMarksCurrent(t *testing.T) {
	kb := CreateModelsKeyboard([]string{"maya/qwen", "openai/gpt"}, "maya/qwen")
	rows, _ := kb["buttons"].([][]map[string]interface{})
	if len(rows) != 1 || len(rows[0]) != 2 {
		t.Fatalf("unexpected keyboard layout: %v", kb)
	}
	if rows[0][0]["color"] != "positive" || rows[0][1]["color"] != "secondary" {
		t.Fatalf("current model not marked: %v", rows[0])
	}
	action, _ := rows[0][1]["action"].(map[string]interface{})
	payload, _ := action["payload"].(string)
	if !strings.Contains(payload, `"command":"model_switch"`) || !strings.Contains(payload, `"ref":"openai/gpt"`) {
		t.Fatalf("button payload %q does not switch to openai/gpt", payload)
	}
}

// TestModelsKeyboardLabelsFitVKLimit covers the live 911 failure: long
// "provider/id" refs used verbatim as labels made VK reject the whole
// keyboard (labels > 40 chars). Labels must fit VK's cap, stay distinct for
// sibling model ids, and keep the full ref in the callback payload.
func TestModelsKeyboardLabelsFitVKLimit(t *testing.T) {
	refs := []string{
		"maya/qwen3.8-flash-next-unsloth-ud-q4_k_xl",
		"maya/qwen3.8-flash-next-unsloth-ud-q5_k_xl",
		"maya/qwen3.8-flash-next-unsloth-ud-q6_k_xl",
		"ds41-cluster/DeepSeek-V4.1-Flash-1017",
	}
	kb := CreateModelsKeyboard(refs, refs[2])
	rows, _ := kb["buttons"].([][]map[string]interface{})

	seen := make(map[string]string, len(refs))
	payloadRefs := make(map[string]bool, len(refs))
	for _, row := range rows {
		for _, btn := range row {
			action, _ := btn["action"].(map[string]interface{})
			label, _ := action["label"].(string)
			if n := len([]rune(label)); n > vkButtonLabelLimit {
				t.Fatalf("label %q is %d runes, VK rejects > %d", label, n, vkButtonLabelLimit)
			}
			if prev, dup := seen[label]; dup {
				t.Fatalf("labels %q and %q collide", prev, label)
			}
			seen[label] = label

			var payload struct {
				Command string `json:"command"`
				Ref     string `json:"ref"`
			}
			raw, _ := action["payload"].(string)
			if err := json.Unmarshal([]byte(raw), &payload); err != nil {
				t.Fatalf("payload %q: %v", raw, err)
			}
			if payload.Command != "model_switch" {
				t.Fatalf("payload %q: command %q", raw, payload.Command)
			}
			payloadRefs[payload.Ref] = true
		}
	}
	for _, ref := range refs {
		if !payloadRefs[ref] {
			t.Fatalf("no button carries the full ref %q", ref)
		}
	}
}

// TestSendTurnResultFallsBackToPlainText covers the second half of the live
// failure: when VK rejects the keyboard, the model list was dropped and the
// peer saw nothing. The text must still be delivered without the keyboard.
func TestSendTurnResultFallsBackToPlainText(t *testing.T) {
	var mu sync.Mutex
	var sent []string
	keyboardAttempts := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.ParseForm()
		mu.Lock()
		defer mu.Unlock()
		if r.Form.Get("keyboard") != "" {
			keyboardAttempts++
			fmt.Fprint(w, `{"error":{"error_code":911,"error_msg":"Keyboard format is invalid"}}`)
			return
		}
		sent = append(sent, r.Form.Get("message"))
		fmt.Fprint(w, `{"response":999}`)
	}))
	defer srv.Close()

	c := NewBotClient("test-token")
	c.baseURL = srv.URL + "/"
	h := NewBotHandler(c, &recordingBackend{}, nil, 0, 0, "", nil)
	h.setPendingKeyboard(1001, CreateModelsKeyboard([]string{"maya/qwen"}, "maya/qwen"))

	h.sendTurnResult(1001, "Доступные модели:\n  ✓ maya/qwen")

	mu.Lock()
	defer mu.Unlock()
	if keyboardAttempts != 1 {
		t.Fatalf("expected one keyboard attempt, got %d", keyboardAttempts)
	}
	if len(sent) != 1 || !strings.Contains(sent[0], "maya/qwen") {
		t.Fatalf("message not delivered as plain text: %q", sent)
	}
}
