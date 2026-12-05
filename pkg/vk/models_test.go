package vk

import (
	"strings"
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
