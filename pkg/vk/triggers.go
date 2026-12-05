package vk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// Trigger is a config-defined machine action: a shell command to start it
// (start), an optional readiness probe to poll until it exits 0 (status),
// and how long to keep polling (timeout, Go duration, default 15m).
type Trigger struct {
	Name    string `json:"name"`
	Desc    string `json:"desc"`
	Start   string `json:"start"`
	Status  string `json:"status"`
	Timeout string `json:"timeout"`
	// Reply "output" runs Start to completion and sends its output instead of
	// polling Status for readiness.
	Reply string `json:"reply"`
}

const (
	defaultTriggerTimeout = 15 * time.Minute
	defaultOutputTimeout  = 30 * time.Minute
)

// sanitizeTriggers drops unusable entries: no name (it becomes the command),
// or nothing to run and nothing to probe.
func sanitizeTriggers(in []Trigger) []Trigger {
	var out []Trigger
	for _, t := range in {
		if t.Name == "" || (t.Start == "" && t.Status == "") {
			continue
		}
		if t.Reply == "output" && t.Start == "" {
			continue
		}
		out = append(out, t)
	}
	return out
}

func (h *BotHandler) triggerByName(name string) (Trigger, bool) {
	for _, t := range h.triggers {
		if t.Name == name {
			return t, true
		}
	}
	return Trigger{}, false
}

func (h *BotHandler) handleTriggerList(peerID int64) string {
	if len(h.triggers) == 0 {
		return "Триггеры не настроены (раздел \"triggers\" в config.json)."
	}
	lines := []string{"Триггеры (нажмите кнопку или /<имя>):"}
	for _, t := range h.triggers {
		lines = append(lines, fmt.Sprintf("/%s — %s", t.Name, t.Desc))
	}
	h.setPendingKeyboard(peerID, CreateTriggersKeyboard(h.triggers))
	return strings.Join(lines, "\n")
}

func (h *BotHandler) handleTrigger(t Trigger, peerID int64) string {
	if t.Reply == "output" {
		if _, running := h.runningTriggers.LoadOrStore(t.Name, struct{}{}); running {
			return fmt.Sprintf("⏳ %s: уже выполняется.", t.descOrName())
		}
		go func() {
			defer h.runningTriggers.Delete(t.Name)
			h.sendLongTriggerReply(peerID, h.executeTriggerOutput(t))
		}()
		return fmt.Sprintf("Запускаю %s... пришлю вывод по завершении.", t.descOrName())
	}
	if t.Status != "" {
		if out, ready := h.probeTrigger(t); ready {
			return fmt.Sprintf("✅ %s: уже активно.", t.descOrName())
		} else if len(out) > 0 {
			return fmt.Sprintf("❌ %s: проверка не прошла:\n%s", t.descOrName(), truncateText(out, 1500, "\n…"))
		}
	}
	go h.runTrigger(t, peerID)
	return fmt.Sprintf("Запускаю %s... ответ пришлёт по готовности.", t.descOrName())
}

func (h *BotHandler) runTrigger(t Trigger, peerID int64) {
	if out, err := h.runTriggerCommand(t.Start, 5*time.Minute); err != nil {
		h.sendTriggerReply(peerID, fmt.Sprintf("❌ %s: запуск не удался: %v\n%s", t.descOrName(), err, truncateText(out, 1500, "\n…")))
		return
	}
	if t.Status == "" {
		h.sendTriggerReply(peerID, fmt.Sprintf("✅ %s: выполнено.", t.descOrName()))
		return
	}
	timeout := defaultTriggerTimeout
	if t.Timeout != "" {
		if d, err := time.ParseDuration(t.Timeout); err == nil && d > 0 {
			timeout = d
		}
	}
	deadline := time.Now().Add(timeout)
	var lastOut string
	for {
		out, ready := h.probeTrigger(t)
		lastOut = out
		if ready {
			h.sendTriggerReply(peerID, fmt.Sprintf("✅ %s — готово.", t.descOrName()))
			return
		}
		if time.Now().After(deadline) {
			h.sendTriggerReply(peerID, fmt.Sprintf("❌ %s: не готово за %s.\n%s", t.descOrName(), timeout, truncateText(lastOut, 1500, "\n…")))
			return
		}
		time.Sleep(5 * time.Second)
	}
}

func (t Trigger) descOrName() string {
	if t.Desc != "" {
		return t.Desc
	}
	return "/" + t.Name
}

func (h *BotHandler) probeTrigger(t Trigger) (string, bool) {
	out, err := h.runTriggerCommand(t.Status, 15*time.Second)
	return out, err == nil
}

func (h *BotHandler) runTriggerCommand(command string, timeout time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "sh", "-c", command).CombinedOutput()
	return string(out), err
}

// runTriggerCommandWithGroup is runTriggerCommand for long output commands: the
// shell gets its own process group, so a timeout kills the script's children
// too instead of orphaning them.
func (h *BotHandler) runTriggerCommandWithGroup(command string, timeout time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.Command("sh", "-c", command)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	if err := cmd.Start(); err != nil {
		return "", err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return buf.String(), err
	case <-ctx.Done():
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		<-done
		return buf.String(), ctx.Err()
	}
}

func (h *BotHandler) sendTriggerReply(peerID int64, text string) {
	if h.vkClient == nil {
		return
	}
	if _, err := h.vkClient.SendMessageWithKeyboard(peerID, truncateText(text, 2000, "\n…"), nil); err != nil && h.log != nil {
		h.log.WarnLogf("trigger reply: %v", err)
	}
}

// executeTriggerOutput runs Start to completion and formats its output as a
// user-facing reply. The timeout is the trigger's own, or 30m by default.
func (h *BotHandler) executeTriggerOutput(t Trigger) string {
	timeout := defaultOutputTimeout
	if t.Timeout != "" {
		if d, err := time.ParseDuration(t.Timeout); err == nil && d > 0 {
			timeout = d
		}
	}
	out, err := h.runTriggerCommandWithGroup(t.Start, timeout)
	body := strings.TrimSpace(out)
	if err != nil {
		reply := fmt.Sprintf("❌ %s: ошибка: %v", t.descOrName(), err)
		if body != "" {
			reply += "\n" + body
		}
		return truncateText(reply, 8000, "\n…")
	}
	if body == "" {
		return fmt.Sprintf("✅ %s: выполнено (без вывода).", t.descOrName())
	}
	return fmt.Sprintf("✅ %s:\n%s", t.descOrName(), truncateText(body, 8000, "\n…"))
}

// sendLongTriggerReply sends command output without the 2000-char trigger cap;
// BotClient.SendMessage splits long text into numbered VK messages.
func (h *BotHandler) sendLongTriggerReply(peerID int64, text string) {
	if h.vkClient == nil {
		return
	}
	if _, err := h.vkClient.SendMessage(peerID, text); err != nil && h.log != nil {
		h.log.WarnLogf("trigger output reply: %v", err)
	}
}

// CreateTriggersKeyboard builds an inline keyboard of trigger buttons; the
// handler maps each to /<name>.
func CreateTriggersKeyboard(triggers []Trigger) map[string]interface{} {
	var rows [][]map[string]interface{}
	for _, t := range triggers {
		payloadJSON, _ := json.Marshal(map[string]string{
			"command": "trigger",
			"name":    t.Name,
		})
		rows = append(rows, []map[string]interface{}{
			{
				"action": map[string]interface{}{
					"type":    "callback",
					"label":   "/" + t.Name,
					"payload": string(payloadJSON),
				},
				"color": "secondary",
			},
		})
	}

	return map[string]interface{}{
		"inline":  true,
		"buttons": rows,
	}
}
