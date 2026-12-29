package vk

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
)

// normalizeSessionAlias maps the user-facing "default" alias (and empty) to
// the internal alias "" used for the unnamed default session.
func normalizeSessionAlias(alias string) string {
	if alias == "default" {
		return ""
	}
	return alias
}

// SetStateDir points the handler at the gateway's state directory and loads
// the pinned-task state persisted there, so a gateway restart keeps the
// pinned message tied to its session instead of pinning the next message
// again.
func (h *BotHandler) SetStateDir(dir string) {
	if dir == "" {
		return
	}
	h.pinMu.Lock()
	defer h.pinMu.Unlock()
	h.pinStateFile = filepath.Join(dir, "pinned.json")
	data, err := os.ReadFile(h.pinStateFile)
	if err != nil {
		return
	}
	var stored map[string]map[string]int64
	if err := json.Unmarshal(data, &stored); err != nil {
		if h.log != nil {
			h.log.WarnLogf("pinned state %s: %v", h.pinStateFile, err)
		}
		return
	}
	for peerKey, sessions := range stored {
		peerID, err := strconv.ParseInt(peerKey, 10, 64)
		if err != nil || len(sessions) == 0 {
			continue
		}
		h.pinnedTasks[peerID] = sessions
	}
}

func (h *BotHandler) savePinStateLocked() {
	if h.pinStateFile == "" {
		return
	}
	stored := make(map[string]map[string]int64, len(h.pinnedTasks))
	for peerID, sessions := range h.pinnedTasks {
		if len(sessions) > 0 {
			stored[strconv.FormatInt(peerID, 10)] = sessions
		}
	}
	data, err := json.MarshalIndent(stored, "", "  ")
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(h.pinStateFile), 0o755); err != nil {
		if h.log != nil {
			h.log.WarnLogf("pinned state dir: %v", err)
		}
		return
	}
	tmp := h.pinStateFile + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		if h.log != nil {
			h.log.WarnLogf("pinned state write: %v", err)
		}
		return
	}
	if err := os.Rename(tmp, h.pinStateFile); err != nil && h.log != nil {
		h.log.WarnLogf("pinned state rename: %v", err)
	}
}

// activeSessionAlias returns the alias of the peer's active session ("" =
// the default session).
func (h *BotHandler) activeSessionAlias(peerID int64) string {
	_, active, err := h.backend.ListSessionAliases(peerID)
	if err != nil {
		return ""
	}
	return active
}

func (h *BotHandler) pinnedTaskCMID(peerID int64, alias string) int64 {
	h.pinMu.Lock()
	defer h.pinMu.Unlock()
	return h.pinnedTasks[peerID][alias]
}

// pinSessionTask pins the first user message of the peer's active session
// (the task statement) so the chat header always shows what is being worked
// on. Later messages of the same session leave the pin alone.
func (h *BotHandler) pinSessionTask(peerID, cmid int64) {
	if cmid == 0 || h.vkClient == nil {
		return
	}
	alias := h.activeSessionAlias(peerID)
	if h.pinnedTaskCMID(peerID, alias) != 0 {
		return
	}
	if err := h.vkClient.PinMessage(peerID, cmid); err != nil {
		if h.log != nil {
			h.log.WarnLogf("pin task message cmid=%d for peer %d: %v", cmid, peerID, err)
		}
		return
	}
	h.pinMu.Lock()
	if h.pinnedTasks[peerID] == nil {
		h.pinnedTasks[peerID] = make(map[string]int64)
	}
	h.pinnedTasks[peerID][alias] = cmid
	h.savePinStateLocked()
	h.pinMu.Unlock()
	if h.log != nil {
		h.log.InfoLogf("Pinned task message cmid=%d for peer %d (session %q)", cmid, peerID, alias)
	}
}

// pinGoalMessage pins the /goal message itself, replacing any previous pin
// (unlike pinSessionTask, which only pins the first message of a session).
// The cmid is remembered as the session's task message, so switching back
// to the session re-pins it.
func (h *BotHandler) pinGoalMessage(peerID, cmid int64) {
	if cmid == 0 || h.vkClient == nil {
		return
	}
	if err := h.vkClient.PinMessage(peerID, cmid); err != nil {
		if h.log != nil {
			h.log.WarnLogf("pin goal message cmid=%d for peer %d: %v", cmid, peerID, err)
		}
		return
	}
	alias := h.activeSessionAlias(peerID)
	h.pinMu.Lock()
	if h.pinnedTasks[peerID] == nil {
		h.pinnedTasks[peerID] = make(map[string]int64)
	}
	h.pinnedTasks[peerID][alias] = cmid
	h.savePinStateLocked()
	h.pinMu.Unlock()
	if h.log != nil {
		h.log.InfoLogf("Pinned goal message cmid=%d for peer %d (session %q)", cmid, peerID, alias)
	}
}

// unpinSessionTask removes the pin of the given session. forget drops the
// session's remembered task message too (used when the session is reset);
// otherwise the message stays remembered so switching back re-pins it.
func (h *BotHandler) unpinSessionTask(peerID int64, alias string, forget bool) {
	cmid := h.pinnedTaskCMID(peerID, alias)
	if cmid == 0 {
		if forget {
			h.dropPinnedTask(peerID, alias)
		}
		return
	}
	if h.vkClient != nil {
		if err := h.vkClient.UnpinMessage(peerID); err != nil {
			if h.log != nil {
				h.log.WarnLogf("unpin task message cmid=%d for peer %d: %v", cmid, peerID, err)
			}
			return
		}
	}
	if forget {
		h.dropPinnedTask(peerID, alias)
	}
	if h.log != nil {
		h.log.InfoLogf("Unpinned task message cmid=%d for peer %d (session %q)", cmid, peerID, alias)
	}
}

// switchPinnedTask moves the chat pin to the session being entered: the
// entered session's remembered task message is pinned (VK replaces the
// previous pin), or the chat is left unpinned when the entered session has
// no task message yet.
func (h *BotHandler) switchPinnedTask(peerID int64, oldAlias, newAlias string) {
	if h.vkClient == nil {
		return
	}
	if newCMID := h.pinnedTaskCMID(peerID, newAlias); newCMID != 0 {
		if err := h.vkClient.PinMessage(peerID, newCMID); err != nil && h.log != nil {
			h.log.WarnLogf("pin task message cmid=%d for peer %d: %v", newCMID, peerID, err)
		}
		return
	}
	h.unpinSessionTask(peerID, oldAlias, false)
}

// forgetDeletedSession drops the deleted session's task message, unpinning
// the chat when that session was the active (pinned) one.
func (h *BotHandler) forgetDeletedSession(peerID int64, alias string, wasActive bool) {
	if wasActive {
		h.unpinSessionTask(peerID, alias, true)
		return
	}
	h.dropPinnedTask(peerID, alias)
}

func (h *BotHandler) dropPinnedTask(peerID int64, alias string) {
	h.pinMu.Lock()
	defer h.pinMu.Unlock()
	m, ok := h.pinnedTasks[peerID]
	if !ok {
		return
	}
	delete(m, alias)
	if len(m) == 0 {
		delete(h.pinnedTasks, peerID)
	}
	h.savePinStateLocked()
}
