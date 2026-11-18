// Package vk — tests for /sessions rendering: a small session list is
// offered as an inline switch keyboard (button → /switch <alias>), a large
// one stays a plain text listing; and the session_switch callback payload
// maps to the switch command.
package vk

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// sessionsStubBackend answers the session listing with canned data; the
// rest of the AgentBackend surface comes from recordingBackend.
type sessionsStubBackend struct {
	recordingBackend
	aliases []string
	active  string
	list    string
}

func (b sessionsStubBackend) ListSessions(peerID int64) (string, error) { return b.list, nil }
func (b sessionsStubBackend) ListSessionAliases(peerID int64) ([]string, string, error) {
	return b.aliases, b.active, nil
}

func kbButtons(kb map[string]interface{}) []map[string]interface{} {
	rows, _ := kb["buttons"].([][]map[string]interface{})
	var out []map[string]interface{}
	for _, r := range rows {
		out = append(out, r...)
	}
	return out
}

func buttonPayloadAlias(t *testing.T, btn map[string]interface{}) (label, command, alias string) {
	t.Helper()
	action, _ := btn["action"].(map[string]interface{})
	label, _ = action["label"].(string)
	var payload struct {
		Command string `json:"command"`
		Alias   string `json:"alias"`
	}
	if err := json.Unmarshal([]byte(action["payload"].(string)), &payload); err != nil {
		t.Fatalf("button payload not JSON: %v", err)
	}
	return label, payload.Command, payload.Alias
}

// TestHandleSessionsSmallListShowsKeyboard: < sessionsKeyboardLimit sessions
// → header text + pending inline keyboard; the active session is ▶/positive,
// the default session switches as "default", every button carries
// session_switch with its alias.
func TestHandleSessionsSmallListShowsKeyboard(t *testing.T) {
	h := NewBotHandler(nil, &sessionsStubBackend{
		aliases: []string{"proj", "", "old"},
		active:  "proj",
	}, nil, 0, 0, "", nil)

	reply := h.handleSessions(1)
	if !strings.Contains(reply, "переключ") {
		t.Fatalf("keyboard reply = %q, want a switch hint", reply)
	}
	kb := h.popPendingKeyboard(1)
	if kb == nil {
		t.Fatal("small session list must stage a pending keyboard")
	}
	if kb["inline"] != true {
		t.Fatalf("sessions keyboard must be inline: %v", kb["inline"])
	}
	btns := kbButtons(kb)
	if len(btns) != 3 {
		t.Fatalf("want 3 buttons, got %d", len(btns))
	}
	label, cmd, alias := buttonPayloadAlias(t, btns[0])
	if cmd != "session_switch" || alias != "proj" {
		t.Fatalf("active button payload: cmd=%q alias=%q", cmd, alias)
	}
	if !strings.HasPrefix(label, "▶ ") {
		t.Fatalf("active button must be marked ▶: %q", label)
	}
	if btns[0]["color"] != "positive" || btns[1]["color"] != "secondary" {
		t.Fatalf("colors: active=%v other=%v", btns[0]["color"], btns[1]["color"])
	}
	if _, _, alias := buttonPayloadAlias(t, btns[1]); alias != "default" {
		t.Fatalf("default session must switch as \"default\", got %q", alias)
	}
}

// TestHandleSessionsLargeListStaysText: at sessionsKeyboardLimit sessions
// and up, no keyboard is staged and the plain listing is returned.
func TestHandleSessionsLargeListStaysText(t *testing.T) {
	aliases := make([]string, 0, sessionsKeyboardLimit)
	for range sessionsKeyboardLimit {
		aliases = append(aliases, fmt.Sprintf("s%d", len(aliases)))
	}
	h := NewBotHandler(nil, &sessionsStubBackend{
		aliases: aliases,
		active:  "s0",
		list:    "▶ s0 — /w (last used —)",
	}, nil, 0, 0, "", nil)

	reply := h.handleSessions(1)
	if reply != "▶ s0 — /w (last used —)" {
		t.Fatalf("large list must return the text listing, got %q", reply)
	}
	if kb := h.popPendingKeyboard(1); kb != nil {
		t.Fatal("no keyboard must be staged for a large session list")
	}
}

// TestHandleSessionsEmptyStaysText: no sessions → the "Сессий нет" hint,
// no keyboard.
func TestHandleSessionsEmptyStaysText(t *testing.T) {
	h := NewBotHandler(nil, &sessionsStubBackend{list: "Сессий нет. /new <имя> [путь] — создать."}, nil, 0, 0, "", nil)
	reply := h.handleSessions(1)
	if !strings.Contains(reply, "Сессий нет") {
		t.Fatalf("empty listing = %q", reply)
	}
	if kb := h.popPendingKeyboard(1); kb != nil {
		t.Fatal("empty session list must not stage a keyboard")
	}
}

// TestPayloadToCommandSessionSwitch: a session button maps to /switch.
func TestPayloadToCommandSessionSwitch(t *testing.T) {
	h := NewBotHandler(nil, &sessionsStubBackend{}, nil, 0, 0, "", nil)
	payload, _ := json.Marshal(map[string]string{"command": "session_switch", "alias": "proj"})
	if got := h.payloadToCommand(string(payload)); got != "/switch proj" {
		t.Fatalf("session_switch payload → %q, want \"/switch proj\"", got)
	}
}
