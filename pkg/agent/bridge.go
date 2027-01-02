// Package agent implements the VK-side bridge to oh-my-pi agent processes.
//
// Architecture: one `omp --mode rpc` subprocess per VK peer (one agent
// session per process, working directory pinned at spawn via --cwd). The
// subprocess speaks newline-delimited JSON over stdio (protocol v2: oversized
// frames arrive as base64 rpc_chunk sequences that are reassembled here).
//
// Per peer:
//   - idle message  -> "prompt" command; the turn ends on agent_end with
//     isTerminal absent or true (a field set to false means the agent
//     deferred completion and will continue — keep waiting)
//   - streaming msg -> "steer" command
//   - /clear, /newsession -> process killed and respawned (/newsession also
//     switches --cwd, /clear keeps the current one)
//   - /models /r    -> "get_available_models" / "set_model"
//
// Streaming events (text_delta, thinking_delta, tool_execution_start, ...)
// are demuxed by a per-process event pump; thinking/tool lines can be
// mirrored to a second VK peer, and the final assistant text is delivered
// back to the originating VK peer when the turn terminates.
package agent

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"omp-vk-gateway/pkg/logger"
	"omp-vk-gateway/pkg/vk"
)

// ErrProcessFailed reports that the agent subprocess failed to start.
var ErrProcessFailed = errors.New("agent process failed")

// Bridge owns one lazily-spawned omp RPC subprocess per VK peer.
type Bridge struct {
	mu             sync.Mutex
	peers          map[int64]*peerSession
	agentCmd       []string
	extraArgs      []string
	stateDir       string // per-peer state files for restart survival
	sessionDir     string // default oh-my-pi session storage dir for fresh spawns
	log            *logger.Logger
	thinker        func(peerID int64, line string) error
	textSink       func(peerID int64, text string) error
	runAgentResult func(peerID int64, text string) error
	reRunResult    func(peerID int64, text string) error
	readyTimeout   time.Duration
	subagentLevel  string // subagent mirroring: off | progress | events
	vkToken        string // bot token injected into agents as VK_TOKEN (see spawn)
}

// NewBridge creates the bridge. agentCmd is the full command line of the
// omp executable in rpc mode, e.g.
// ["/home/user/.bun/bin/omp", "--mode", "rpc"]. extraArgs are appended
// before --cwd (e.g. --model, --thinking, --approval-mode).
func NewBridge(agentCmd []string, extraArgs []string, log *logger.Logger) *Bridge {
	return &Bridge{
		peers:        make(map[int64]*peerSession),
		agentCmd:     agentCmd,
		extraArgs:    extraArgs,
		log:          log,
		readyTimeout: 60 * time.Second,
	}
}

// SetVkToken sets the bot token handed to every spawned agent as VK_TOKEN
// (with VK_PEER_ID of the agent's chat and VK_GROUP_ID=0 for auto-resolve).
// mcp-vk-files inherits these through omp, so each gateway's agents send
// files to their own bot's current chat instead of a shared default.
func (b *Bridge) SetVkToken(token string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.vkToken = token
}

func (b *Bridge) vkTokenValue() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.vkToken
}

// SetStateDir points the bridge at a directory where session state files
// live: agent-state.json (the default session), agent-state-<alias>.json
// (named sessions) and active-<peerID>.json pointers to each peer's
// active session (workdir, oh-my-pi session id/file, in-flight run_agent
// descriptors), so a restarted gateway can respawn each coprocess with
// --resume <sessionFile> (same conversation context) and re-issue
// run_agent work that was in flight.
func (b *Bridge) SetStateDir(dir string) {
	b.mu.Lock()
	b.stateDir = dir
	b.mu.Unlock()
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		b.log.WarnLogf("agent state dir %q: %v", dir, err)
	}
}

// SetSessionDir sets the default oh-my-pi session storage directory for
// spawns that have no --resume target. It isolates each instance's fresh
// sessions: without it oh-my-pi attaches a no-resume spawn to the newest
// session of the working directory, so several instances sharing a workdir
// would silently share one conversation.
func (b *Bridge) SetSessionDir(dir string) {
	b.mu.Lock()
	b.sessionDir = dir
	b.mu.Unlock()
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		b.log.WarnLogf("agent session dir %q: %v", dir, err)
	}
}

func (b *Bridge) sessionDirValue() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.sessionDir
}

// stateFileLocked resolves a state file name (agent-state.json for the
// default session, agent-state-<alias>.json for a named one) inside the
// configured state dir.
func (b *Bridge) stateFileLocked(name string) string {
	if b.stateDir == "" {
		return ""
	}
	return filepath.Join(b.stateDir, name)
}

// persistStateLocked atomically writes the session's state file
// (tmp+rename): agent-state.json for the default session,
// agent-state-<alias>.json for a named one. No-op when no state dir is
// configured. Caller holds s.mu.
func (b *Bridge) persistStateLocked(s *peerSession) {
	f := b.stateFileLocked(s.stateNameLocked())
	if f == "" {
		return
	}
	data, err := json.Marshal(peerState{
		Workdir:      s.workdir,
		SessionID:    s.resumeSessionID,
		SessionFile:  s.resumeSessionFile,
		Model:        s.model,
		InFlightRuns: s.inFlightRuns,
		LastPrompt:   s.lastPrompt,
		Alias:        s.alias,
		PeerID:       s.peerID,
		LastUsed:     nowRFC3339(),
	})
	if err != nil {
		return
	}
	if os.WriteFile(f+".tmp", data, 0o644) != nil {
		return
	}
	_ = os.Rename(f+".tmp", f)
}

// refreshSessionState captures the coprocess's current oh-my-pi session
// (id + on-disk file) for a later --resume and persists it. A failed
// capture is logged and ignored: the next capture point retries.
func (b *Bridge) refreshSessionState(s *peerSession, proc *process) {
	// No ready() gate: the coprocess is already ready (the post-ready capture
	// runs before markReady, and the agent_end capture runs after). The
	// request timeout is the safety for a dead or not-yet-responding process.
	if proc == nil || proc.done() {
		return
	}
	resp, err := b.request(s, proc, context.Background(), "get_state", nil, 10*time.Second)
	if err != nil {
		s.debugf("session state refresh: %v", err)
		return
	}
	var st rpcSessionState
	if json.Unmarshal(resp.Data, &st) != nil {
		return
	}
	s.mu.Lock()
	s.resumeSessionID = st.SessionID
	s.resumeSessionFile = st.SessionFile
	b.persistStateLocked(s)
	s.mu.Unlock()
}

// runDescriptor is one persisted in-flight run_agent (agent + task) so an
// interrupted run can be re-issued after a gateway restart.
type runDescriptor struct {
	Agent string `json:"agent"`
	Task  string `json:"task"`
}

// peerState is one session state file (agent-state.json for the default
// session, agent-state-<alias>.json for a named one). Sessions are keyed
// by alias; a peer points at its active session via active-<peerID>.json.
type peerState struct {
	Workdir     string `json:"workdir,omitempty"`
	SessionID   string `json:"sessionId,omitempty"`
	SessionFile string `json:"sessionFile,omitempty"`
	// Model is the user-selected "provider/model" override chosen with
	// /r. It is per session and re-applied after a respawn/restart.
	Model        string                    `json:"model,omitempty"`
	InFlightRuns map[string]*runDescriptor `json:"inFlightRuns,omitempty"`
	// LastPrompt is the plain-text prompt of the peer's in-flight normal turn
	// (empty once the turn settles). A restart/reboot with a non-empty value
	// re-sends it as a fresh prompt on the --resume session: oh-my-pi does not
	// auto-continue a dangling turn, and /retry no-ops on a hard-kill that
	// leaves only a user message, so re-prompting is the only robust re-issue.
	LastPrompt string `json:"lastPrompt,omitempty"`
	// Alias is the user-chosen session name ("" = the default session).
	Alias string `json:"alias,omitempty"`
	// PeerID is the peer that last owned this session. The default file
	// has no other identity (it is not named after the peer anymore);
	// named sessions are keyed by alias.
	PeerID int64 `json:"peerId,omitempty"`
	// LastUsed is the RFC3339 UTC timestamp of the last persist; the
	// /sessions listing sorts by it.
	LastUsed string `json:"lastUsed,omitempty"`
}

// ResumePeers restores persisted state after a gateway restart. The active
// pointer (active-<peerID>.json) is the cold-start contract: each peer is
// seeded from the session its pointer names (the default agent-state.json
// when the pointer is absent or empty) so the respawn comes up with
// --resume <sessionFile> on the active alias's session and its workdir,
// and every in-flight run_agent / in-flight prompt is re-issued (the
// interrupted run's disk state survives; oh-my-pi has no subagent-resume
// RPC, so a restart is the honest recovery). Legacy per-peer files
// (agent-state-<peerID>.json, pre-named-sessions) are migrated to the
// default file. State files are kept so a further restart re-issues again.
func (b *Bridge) ResumePeers() {
	b.mu.Lock()
	dir := b.stateDir
	hasCmd := len(b.agentCmd) > 0
	b.mu.Unlock()
	if dir == "" {
		return
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}

	// Pass 1: active pointers — the authoritative per-peer session choice.
	seeded := map[int64]bool{}
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasPrefix(name, activeFilePrefix) || !strings.HasSuffix(name, stateFileSuffix) {
			continue
		}
		peerID, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(name, activeFilePrefix), stateFileSuffix), 10, 64)
		if err != nil {
			continue
		}
		alias, ok := readActivePointer(filepath.Join(dir, name))
		if !ok {
			continue
		}
		st, found := loadStateFile(filepath.Join(dir, stateFileName(alias)))
		if !found && alias == "" {
			// The default session may still sit in this peer's legacy file.
			if b.migrateLegacyState(peerID) {
				st, found = loadStateFile(filepath.Join(dir, defaultStateFileName))
			}
		}
		if !found {
			seeded[peerID] = true
			if b.log != nil {
				b.log.WarnLogf("resume peer %d: session %s not found; starting fresh", peerID, sessionLabel(alias))
			}
			b.resumePeer(peerID, alias, peerState{}, hasCmd)
			continue
		}
		// A stale pointer from an old peer must not resurrect another
		// peer's session: the state file records its owner, and only that
		// peer resumes it (the default file is picked up in pass 2).
		if st.PeerID != 0 && st.PeerID != peerID {
			if b.log != nil {
				b.log.WarnLogf("resume peer %d: active pointer %q names a session of peer %d; skipping", peerID, sessionLabel(alias), st.PeerID)
			}
			continue
		}
		seeded[peerID] = true
		b.resumePeer(peerID, alias, st, hasCmd)
	}

	// Pass 2: default + legacy files for peers without a pointer.
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if name == defaultStateFileName {
			// The default file carries no peer in its name; its PeerID
			// field says whose session it is. Peers with a pointer were
			// already seeded from their alias file.
			st, found := loadStateFile(filepath.Join(dir, name))
			if !found || st.PeerID == 0 || seeded[st.PeerID] {
				continue
			}
			seeded[st.PeerID] = true
			b.resumePeer(st.PeerID, "", st, hasCmd)
			continue
		}
		if !strings.HasPrefix(name, stateFilePrefix) || !strings.HasSuffix(name, stateFileSuffix) {
			continue
		}
		// Legacy per-peer file (agent-state-<peerID>.json): migrate it to
		// the default file, content intact. Named sessions (non-numeric
		// names) resume only through their peer's active pointer.
		peerID, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimPrefix(name, stateFilePrefix), stateFileSuffix), 10, 64)
		if err != nil || seeded[peerID] {
			continue
		}
		if !b.migrateLegacyState(peerID) {
			if b.log != nil {
				b.log.WarnLogf("resume peer %d: legacy %s left in place (default session file already exists)", peerID, name)
			}
			continue
		}
		seeded[peerID] = true
		if st, found := loadStateFile(filepath.Join(dir, defaultStateFileName)); found {
			b.resumePeer(peerID, "", st, hasCmd)
		}
	}
}

// resumePeer seeds one peer session from a persisted state file and
// re-issues its interrupted work. The respawn itself is lazy:
// EnsureSession (or the first message) spawns the coprocess with the
// resume target and workdir installed here. Re-issue is gated on a usable
// agent command so unit tests (no coprocess command configured) still
// exercise state restoration + descriptor consumption; production always
// sets one.
func (b *Bridge) resumePeer(peerID int64, alias string, st peerState, hasCmd bool) {
	s := b.session(peerID)
	s.mu.Lock()
	s.alias = alias
	if st.Workdir != "" {
		s.workdir = st.Workdir
	}
	s.model = st.Model
	s.resumeSessionID = st.SessionID
	s.resumeSessionFile = st.SessionFile
	s.inFlightRuns = map[string]*runDescriptor{}
	for id, r := range st.InFlightRuns {
		s.inFlightRuns[id] = r
	}
	s.lastPrompt = st.LastPrompt
	b.persistStateLocked(s)
	s.mu.Unlock()
	// Re-issue interrupted @agent runs.
	if len(st.InFlightRuns) > 0 {
		if !hasCmd {
			if b.log != nil {
				b.log.WarnLogf("peer %d: %d in-flight run(s) not re-issued (no agent command)", peerID, len(st.InFlightRuns))
			}
		} else {
			b.log.InfoLogf("peer %d: re-issuing %d in-flight run(s) after restart", peerID, len(st.InFlightRuns))
			for _, r := range st.InFlightRuns {
				if r == nil {
					continue
				}
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
				if err := b.RunAgent(ctx, r.Agent, r.Task, peerID); err != nil {
					b.log.WarnLogf("peer %d: re-issue @%s run failed: %v", peerID, r.Agent, err)
				}
				cancel()
			}
		}
	}
	// Re-issue the interrupted main-bot turn: re-send the last in-flight
	// prompt as a fresh turn on the --resume session. The answer is
	// delivered via the reRunResult callback (no ProcessMessage waiter).
	if st.LastPrompt != "" {
		if !hasCmd {
			if b.log != nil {
				b.log.WarnLogf("peer %d: in-flight turn not re-issued (no agent command)", peerID)
			}
		} else {
			if b.log != nil {
				b.log.InfoLogf("peer %d: re-issuing in-flight turn after restart: %.120s", peerID, st.LastPrompt)
			}
			go func(peerID int64, prompt string) {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
				defer cancel()
				text, err := b.ProcessMessage(ctx, prompt, peerID)
				if err != nil {
					if b.log != nil {
						b.log.WarnLogf("peer %d: re-run turn failed: %v", peerID, err)
					}
					return
				}
				if text == "" {
					return
				}
				b.mu.Lock()
				cb := b.reRunResult
				b.mu.Unlock()
				if cb == nil {
					return
				}
				if err := cb(peerID, text); err != nil && b.log != nil {
					b.log.WarnLogf("peer %d: re-run result delivery failed: %v", peerID, err)
				}
			}(peerID, st.LastPrompt)
		}
	}
	// Keep the state file: the re-issued work re-persists its own
	// descriptors below, so a further restart (double reboot, restarter
	// churn) still finds the work and re-issues it again.
}

// SetThinkingCallback registers the mirror sink (peerID, line) for
// thinking and tool-start lines.
func (b *Bridge) SetThinkingCallback(fn func(peerID int64, line string) error) {
	b.mu.Lock()
	b.thinker = fn
	b.mu.Unlock()
}

// SetTextCallback registers the sink (peerID, text) for completed assistant
// text messages. It delivers each text answer immediately, so a long or
// steered turn is not silent until a terminal agent_end.
func (b *Bridge) SetTextCallback(fn func(peerID int64, text string) error) {
	b.mu.Lock()
	b.textSink = fn
	b.mu.Unlock()
}

func (b *Bridge) deliverAssistantText(s *peerSession, text string) {
	if text == "" {
		return
	}
	s.mu.Lock()
	suppressed := s.suppressOutput
	s.mu.Unlock()
	if suppressed {
		return
	}
	b.mu.Lock()
	fn := b.textSink
	b.mu.Unlock()
	if fn == nil {
		return
	}
	if err := fn(s.peerID, text); err != nil && b.log != nil {
		b.log.WarnLogf("Failed to deliver assistant text to peer %d: %v", s.peerID, err)
	}
}

// SetSubagentSubscription toggles mirroring of subagent activity (the
// lead -> developer -> reviewer/qa chain) to the reasoning peer. level is
// "progress" (lifecycle + progress digest) or "events" (full subagent
// session events, incl. reasoning); anything else maps to "off". The
// command is (re)sent to each spawned process after the protocol handshake.
func (b *Bridge) SetSubagentSubscription(level string) {
	switch level {
	case "progress", "events":
	default:
		level = "off"
	}
	b.mu.Lock()
	b.subagentLevel = level
	b.mu.Unlock()
}

func (b *Bridge) subagentSubscriptionLevel() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.subagentLevel
}

// SetRunAgentResultCallback registers the sink for a settled run_agent's
// final text. It is invoked from the event pump when a terminal subagent
// lifecycle frame matches an in-flight run_agent (the frame's
// parentToolCallId carries the run_agent command id). The text is the
// subagent's raw output; delivery to the VK peer is the sink's job.
func (b *Bridge) SetRunAgentResultCallback(fn func(peerID int64, text string) error) {
	b.mu.Lock()
	b.runAgentResult = fn
	b.mu.Unlock()
}

// SetReRunResultCallback registers a sink for a re-issued in-flight turn's
// final text. A restart re-sends the peer's last in-flight prompt on its
// --resume session; the resulting answer has no ProcessMessage waiter, so it
// is delivered to VK via this callback (the user's own chat, unlike a
// directly-launched subagent which surfaces in the reasoning chat).
func (b *Bridge) SetReRunResultCallback(fn func(peerID int64, text string) error) {
	b.mu.Lock()
	b.reRunResult = fn
	b.mu.Unlock()
}

// RunAgent deterministically launches the named subagent with task as its
// full prompt. It is fire-and-forget: the call returns once the coprocess
// accepts the run and does not mark the peer's turn active, so a foreground
// turn and a background subagent may run at once. The subagent's final text
// is delivered through the RunAgentResult callback when its run settles (the
// terminal subagent_lifecycle frame's parentToolCallId carries the run_agent
// command id). ctx cancellation does not abort the in-flight subagent.
func (b *Bridge) RunAgent(ctx context.Context, agent, task string, peerID int64) error {
	s := b.session(peerID)
	s.startIfNeeded()
	for range 20 {
		proc, err := s.waitReady(ctx)
		if err != nil {
			return err
		}
		if !proc.done() {
			s.mu.Lock()
			stale := s.resetRequested || s.proc != proc
			s.mu.Unlock()
			if !stale {
				id := "vk-" + strconv.FormatInt(peerID, 10) + "-" + proc.nextID()
				payload := map[string]interface{}{
					"id":    id, // overrides request()'s correlation id; run_agent echoes it as parentToolCallId
					"agent": agent,
					"task":  task,
				}
				resp, err := b.request(s, proc, ctx, "run_agent", payload, 15*time.Second)
				if err != nil {
					return fmt.Errorf("run_agent: %w", err)
				}
				if !resp.Success {
					return fmt.Errorf("run_agent %s: %s", agent, resp.Error)
				}
				s.mu.Lock()
				if s.runAgentIDs == nil {
					s.runAgentIDs = map[string]bool{}
				}
				s.runAgentIDs[id] = true
				if s.inFlightRuns == nil {
					s.inFlightRuns = map[string]*runDescriptor{}
				}
				s.inFlightRuns[id] = &runDescriptor{Agent: agent, Task: task}
				b.persistStateLocked(s)
				s.mu.Unlock()
				b.refreshSessionState(s, proc)
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	s.mu.Lock()
	pendingRespawn := s.resetRequested || s.switchRequested
	s.mu.Unlock()
	if pendingRespawn {
		return fmt.Errorf("агент-процесс перезапускается после сброса сессии — отправьте сообщение ещё раз")
	}
	return fmt.Errorf("агент-процесс недоступен")
}

func (b *Bridge) debugf(format string, args ...interface{}) {
	if b.log != nil {
		b.log.DebugLogf(format, args...)
	}
}

func (b *Bridge) session(peerID int64) *peerSession {
	b.mu.Lock()
	defer b.mu.Unlock()
	s, ok := b.peers[peerID]
	if !ok {
		s = b.newPeerSession(peerID)
		b.peers[peerID] = s
	}
	return s
}

func (b *Bridge) newPeerSession(peerID int64) *peerSession {
	s := &peerSession{
		bridge:        b,
		peerID:        peerID,
		turnDone:      make(chan turnResult, 8),
		resetCh:       make(chan struct{}, 8),
		subagentLine:  map[string]string{},
		subagentThink: map[string]*strings.Builder{},
		subagentName:  map[string]string{},
		runAgentIDs:   map[string]bool{},
		inFlightRuns:  map[string]*runDescriptor{},
	}
	go b.supervise(peerID, s)
	return s
}

// EnsureSession lazily starts the peer's agent process (non-blocking).
func (b *Bridge) EnsureSession(peerID int64) {
	s := b.session(peerID)
	s.startIfNeeded()
}

// WorkingDir returns the peer's working directory (empty until spawned).
func (b *Bridge) WorkingDir(peerID int64) string {
	s := b.session(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.workdir
}

// IsStreaming reports whether the peer has an in-flight agent turn.
func (b *Bridge) IsStreaming(peerID int64) bool {
	s := b.session(peerID)
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.turnActive
}

// Abort cancels the peer's active turn (no-op when idle).
func (b *Bridge) Abort(peerID int64) {
	s := b.session(peerID)
	s.abortTurn()
}

// AbortAll cancels every peer's active turn.
func (b *Bridge) AbortAll() {
	b.mu.Lock()
	peers := make([]*peerSession, 0, len(b.peers))
	for _, s := range b.peers {
		peers = append(peers, s)
	}
	b.mu.Unlock()
	for _, s := range peers {
		s.abortTurn()
	}
}

// CloseAll stops every agent subprocess.
func (b *Bridge) CloseAll() {
	b.mu.Lock()
	peers := make([]*peerSession, 0, len(b.peers))
	for _, s := range b.peers {
		peers = append(peers, s)
	}
	b.mu.Unlock()
	for _, s := range peers {
		s.close()
	}
}

// ProcessMessageSilent runs one turn without delivering assistant text or
// thinking lines to the normal VK sinks. Widget requests use it so their
// answer goes only to the widget service chat.
func (b *Bridge) ProcessMessageSilent(ctx context.Context, message string, peerID int64) (string, error) {
	s := b.session(peerID)
	s.mu.Lock()
	if s.turnActive {
		s.mu.Unlock()
		return "", fmt.Errorf("agent is busy with another turn")
	}
	s.suppressOutput = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.suppressOutput = false
		s.mu.Unlock()
	}()
	return b.ProcessMessage(ctx, message, peerID)
}

// ProcessMessage runs one turn for the peer and blocks until it terminates.
// The returned string is the final assistant text (may be empty, e.g. after
// an abort or a local-only command). vk.ErrSessionReset is returned when the
// session was reset or the turn aborted underneath this call.
func (b *Bridge) ProcessMessage(ctx context.Context, message string, peerID int64) (string, error) {
	s := b.session(peerID)
	s.startIfNeeded()

	s.mu.Lock()
	if s.turnActive {
		// A turn is already in flight; steer into it. The reply for this
		// text is delivered with the running turn's final answer.
		s.mu.Unlock()
		if err := b.steer(s, message); err != nil {
			return "", err
		}
		return "", nil
	}
	s.turnActive = true
	s.turnAborted = false
	s.badToolRetries = 0
	s.modelRetries = 0
	s.turnText.Reset()
	s.turnStreamText.Reset()
	s.turnThinking.Reset()
	s.turnError = ""
	s.lastSentText = ""
	s.steerPending = false
	s.steerAnswer = false
	s.goalRun = false
	s.goalStatus = ""
	s.goalStartCh = nil
	s.backgroundTurn = false
	s.resetSubagentStateLocked()
	s.lastPrompt = message
	b.persistStateLocked(s)
	// Discard stale reset notifications queued before this turn started
	// (e.g. by the reset that triggered this process's respawn).
	for {
		select {
		case <-s.resetCh:
			continue
		default:
		}
		break
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.turnActive = false
		s.mu.Unlock()
	}()

	// Wait for a usable process: ready, still current, and not targeted by a
	// pending reset (a reset kills the current process and respawns a new
	// one; prompting the old one would lose the turn).
	var proc *process
	for range 20 {
		p, err := s.waitReady(ctx)
		if err != nil {
			return "", err
		}
		if !p.done() {
			s.mu.Lock()
			stale := s.resetRequested || s.proc != p
			s.mu.Unlock()
			if !stale {
				proc = p
				break
			}
		}
		select {
		case <-ctx.Done():
			return "", vk.ErrSessionReset
		case <-time.After(300 * time.Millisecond):
		}
	}
	if proc == nil {
		s.mu.Lock()
		pending := s.resetRequested || s.switchRequested
		s.mu.Unlock()
		if pending {
			return "", fmt.Errorf("агент-процесс перезапускается после сброса сессии — отправьте сообщение ещё раз")
		}
		return "", fmt.Errorf("агент-процесс недоступен")
	}
	if err := b.prompt(s, proc, message); err != nil {
		return "", err
	}
	// A reset that landed while we selected the process / sent the prompt is
	// not a reset of this turn (its token was queued by the respawn): drop
	// it. A reset landing after this point is real and aborts the turn.
	s.mu.Lock()
	for {
		select {
		case <-s.resetCh:
			continue
		default:
		}
		break
	}
	aborted := s.turnAborted
	s.mu.Unlock()
	if aborted {
		return "", vk.ErrSessionReset
	}
	return s.waitTurnResult(ctx)
}

// SteerText injects a message into the peer's running turn.
func (b *Bridge) SteerText(ctx context.Context, message string, peerID int64) error {
	s := b.session(peerID)
	s.mu.Lock()
	active := s.turnActive
	s.mu.Unlock()
	if !active {
		return fmt.Errorf("нет активного ответа для перенаправления")
	}
	return b.steer(s, message)
}

func (b *Bridge) steer(s *peerSession, message string) error {
	s.mu.Lock()
	proc := s.proc
	s.mu.Unlock()
	if proc == nil || proc.done() {
		return fmt.Errorf("агент-процесс недоступен")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := b.sendCommand(s, proc, ctx, "steer", map[string]interface{}{"message": message}); err != nil {
		return err
	}
	s.mu.Lock()
	s.steerPending = true
	s.mu.Unlock()
	return nil
}

// prompt sends a "prompt" command and records the immediate ack.
func (b *Bridge) prompt(s *peerSession, proc *process, message string) error {
	resp, err := b.request(s, proc, context.Background(), "prompt", map[string]interface{}{"message": message}, 15*time.Second)
	if err != nil {
		return fmt.Errorf("prompt: %w", err)
	}
	// The prompt response encodes whether the agent will run:
	//   - no data: normal message (or a builtin that forwards a prompt) -
	//     the agent turn runs and agent events stream;
	//   - data.agentInvoked=true: skill/builtin that schedules an agent turn;
	//   - data.agentInvoked=false: local-only builtin - the agent will NOT
	//     emit agent_end, so finalize locally.
	var data struct {
		AgentInvoked bool `json:"agentInvoked"`
	}
	if resp.Data != nil {
		_ = json.Unmarshal(resp.Data, &data)
		if !data.AgentInvoked {
			// Local-only completion (e.g. a built-in slash command). The agent
			// will not emit agent_end for it; wait briefly for any command_output
			// or agent_end, then finalize with whatever text was produced.
			go b.finalizeLocalOnly(s)
		}
	}
	return nil
}

func (b *Bridge) finalizeLocalOnly(s *peerSession) {
	select {
	case res := <-s.turnDone:
		s.mu.Lock()
		if s.turnActive {
			s.deliverTurnLocked(res)
		}
		s.mu.Unlock()
	case <-time.After(10 * time.Second):
		s.mu.Lock()
		if s.turnActive {
			s.deliverTurnLocked(turnResult{text: s.turnText.String(), aborted: s.turnAborted})
		}
		s.mu.Unlock()
	}
}

// waitTurnResult blocks until the in-flight turn terminates.
func (s *peerSession) waitTurnResult(ctx context.Context) (string, error) {
	select {
	case <-ctx.Done():
		s.abortTurn()
		return "", vk.ErrSessionReset
	case <-s.resetCh:
		return "", vk.ErrSessionReset
	case res := <-s.turnDone:
		if res.aborted {
			return "", vk.ErrSessionReset
		}
		if res.err != nil {
			return "", res.err
		}
		return res.text, nil
	}
}

// ResetSession stops the peer's agent and respawns it in workdir; an
// empty workdir keeps the peer's current one. The reset respawn opens a
// clean session (resume target, in-flight prompt and run queue dropped).
func (b *Bridge) ResetSession(ctx context.Context, peerID int64, workdir string) error {
	s := b.session(peerID)
	s.requestReset(workdir)
	return nil
}

// Status returns a human-readable multi-line status block.
func (b *Bridge) Status(ctx context.Context, peerID int64) (string, error) {
	s := b.session(peerID)
	s.mu.Lock()
	proc := s.proc
	wd := s.workdir
	active := s.turnActive
	sessionFile := s.resumeSessionFile
	s.mu.Unlock()

	var sb strings.Builder
	if wd != "" {
		sb.WriteString("Рабочая директория: " + wd)
	}
	if active {
		sb.WriteString("\nСостояние: выполняется запрос")
	}

	if proc != nil && !proc.done() && proc.ready() {
		if resp, err := b.request(s, proc, ctx, "get_state", nil, 10*time.Second); err == nil && resp.Success {
			var st rpcSessionState
			if json.Unmarshal(resp.Data, &st) == nil {
				if st.Model != nil {
					sb.WriteString(fmt.Sprintf("\nМодель: %s/%s", st.Model.Provider, st.Model.ID))
				}
				if st.ThinkingLevel != "" {
					sb.WriteString(fmt.Sprintf(" (thinking: %s)", st.ThinkingLevel))
				}
				if st.MessageCount > 0 {
					sb.WriteString(fmt.Sprintf("\nСообщений: %d", st.MessageCount))
				}
				if st.SessionID != "" {
					sb.WriteString(fmt.Sprintf("\nСессия: %s", st.SessionID))
				}
				if st.ContextUsage != nil {
					sb.WriteString(fmt.Sprintf("\nКонтекст: %d / %d токенов (%.0f%%)",
						st.ContextUsage.Tokens, st.ContextUsage.ContextWindow, st.ContextUsage.Percent))
				}
				if st.TokensPerSecond != nil {
					sb.WriteString(fmt.Sprintf("\nСкорость: %.1f ток/с", *st.TokensPerSecond))
				}
				if st.SessionFile != "" {
					sessionFile = st.SessionFile
				}
			}
		}
	}
	if sessionFile != "" {
		if tokens, err := readSessionTokenStats(sessionFile); err == nil {
			sb.WriteString("\n" + formatSessionTokenStats(tokens))
		} else {
			s.debugf("session token stats %q: %v", sessionFile, err)
		}
	}
	return strings.TrimPrefix(sb.String(), "\n"), nil
}

// Models lists the peer's available models and the current "provider/id".
// It waits for the coprocess to finish its startup handshake: /m is often
// the first command sent to a freshly spawned peer, and failing it with
// "агент-процесс недоступен" until the next message would be needlessly
// confusing.
func (b *Bridge) Models(ctx context.Context, peerID int64) ([]vk.ModelRef, string, error) {
	s := b.session(peerID)
	proc, err := s.waitReady(ctx)
	if err != nil {
		return nil, "", fmt.Errorf("агент-процесс недоступен: %w", err)
	}
	if proc.done() {
		return nil, "", fmt.Errorf("агент-процесс недоступен")
	}

	resp, err := b.request(s, proc, ctx, "get_available_models", nil, 15*time.Second)
	if err != nil {
		return nil, "", err
	}
	if !resp.Success {
		if resp.Error != "" {
			return nil, "", fmt.Errorf("get_available_models: %s", resp.Error)
		}
		return nil, "", fmt.Errorf("get_available_models: отклонено агентом")
	}
	var out struct {
		Models []rpcModel `json:"models"`
	}
	if err := json.Unmarshal(resp.Data, &out); err != nil {
		return nil, "", err
	}
	refs := make([]vk.ModelRef, 0, len(out.Models))
	for _, m := range out.Models {
		if m.Provider == "" || m.ID == "" {
			continue
		}
		refs = append(refs, vk.ModelRef{Provider: m.Provider, ID: m.ID})
	}

	current := ""
	if stResp, err := b.request(s, proc, ctx, "get_state", nil, 10*time.Second); err == nil && stResp.Success {
		var st rpcSessionState
		if json.Unmarshal(stResp.Data, &st) == nil && st.Model != nil && st.Model.Provider != "" {
			current = st.Model.Provider + "/" + st.Model.ID
		}
	}
	return refs, current, nil
}

// SetModel switches the peer's model by "provider/model" reference and
// persists the choice with the session. The override is re-applied after a
// respawn, so /clear, /new and a gateway restart keep the selected model
// instead of silently falling back to the launch-time --model.
func (b *Bridge) SetModel(ctx context.Context, peerID int64, ref string) error {
	parts := strings.SplitN(ref, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return fmt.Errorf("ожидался формат provider/model, получено %q (список: /m)", ref)
	}
	s := b.session(peerID)
	proc, err := s.waitReady(ctx)
	if err != nil {
		return fmt.Errorf("агент-процесс недоступен: %w", err)
	}
	if proc.done() {
		return fmt.Errorf("агент-процесс недоступен")
	}
	if err := b.setModelOnProcess(ctx, s, proc, parts[0], parts[1]); err != nil {
		return fmt.Errorf("модель %q: %w", ref, err)
	}
	s.mu.Lock()
	s.model = ref
	b.persistStateLocked(s)
	s.mu.Unlock()
	return nil
}

// setModelOnProcess issues the RPC and turns an explicit agent rejection
// into an error; request itself reports only transport/timeout failures.
func (b *Bridge) setModelOnProcess(ctx context.Context, s *peerSession, proc *process, provider, modelID string) error {
	resp, err := b.request(s, proc, ctx, "set_model", map[string]interface{}{
		"provider": provider,
		"modelId":  modelID,
	}, 15*time.Second)
	if err != nil {
		return err
	}
	if !resp.Success {
		if resp.Error != "" {
			return fmt.Errorf("%s", resp.Error)
		}
		return fmt.Errorf("set_model отклонено агентом")
	}
	return nil
}

// goalStartTimeout bounds how long SetGoal waits for oh-my-pi to schedule the
// first goal continuation turn itself (goal.continuationModes includes "rpc")
// before falling back to sending the objective as a normal prompt.
var goalStartTimeout = 2 * time.Second

func (b *Bridge) waitGoalStart(ctx context.Context, s *peerSession, startCh chan struct{}) bool {
	select {
	case <-startCh:
		s.mu.Lock()
		if s.goalStartCh == startCh {
			s.goalStartCh = nil
		}
		s.mu.Unlock()
		return true
	case <-time.After(goalStartTimeout):
		s.mu.Lock()
		if s.goalStartCh == startCh {
			s.goalStartCh = nil
		}
		s.mu.Unlock()
		return false
	case <-ctx.Done():
		return false
	}
}

// SetGoal starts goal mode on the peer's session with objective, matching the
// TUI `/goal <objective>` lifecycle: the goal is journaled, the goal tool is
// enabled, and goal context is attached to the goal turns. When oh-my-pi is
// configured to auto-continue goals over RPC, goal create starts the first
// continuation turn itself and SetGoal keeps a background turn open across
// continuation turns until the goal finishes or the session settles. Without
// RPC continuation it sends objective as the first prompt.
func (b *Bridge) SetGoal(ctx context.Context, peerID int64, objective string) error {
	objective = strings.TrimSpace(objective)
	if objective == "" {
		return fmt.Errorf("цель не указана")
	}
	s := b.session(peerID)
	proc, err := s.waitReady(ctx)
	if err != nil {
		return fmt.Errorf("агент-процесс недоступен: %w", err)
	}
	if proc.done() {
		return fmt.Errorf("агент-процесс недоступен")
	}

	// oh-my-pi allows only one goal at a time: a leftover paused (or
	// otherwise unfinished) goal makes "create" fail with "Resume or drop
	// the paused goal before creating another", so drop it first.
	s.mu.Lock()
	existingGoalStatus := s.goalStatus
	s.mu.Unlock()
	if existingGoalStatus != "" {
		if _, err := b.request(s, proc, ctx, "goal", map[string]interface{}{"op": "drop"}, 15*time.Second); err != nil {
			return err
		}
	}

	s.mu.Lock()
	startCh, started := s.beginBackgroundGoalRunLocked()
	s.mu.Unlock()

	resp, err := b.request(s, proc, ctx, "goal", map[string]interface{}{
		"op":        "create",
		"objective": objective,
	}, 15*time.Second)
	if err != nil || !resp.Success {
		if started {
			s.mu.Lock()
			s.rollbackBackgroundGoalRunLocked()
			s.mu.Unlock()
		}
		if err != nil {
			return err
		}
		if resp.Error != "" {
			return fmt.Errorf("%s", resp.Error)
		}
		return fmt.Errorf("goal отклонён агентом")
	}

	if !started {
		// Goal context is steered into the running turn by oh-my-pi; mirror
		// the TUI by steering the objective into the same turn too.
		if err := b.steer(s, objective); err != nil {
			s.debugf("goal objective steer failed: %v", err)
		}
		return nil
	}

	if b.waitGoalStart(ctx, s, startCh) {
		return nil
	}
	if ctx.Err() != nil {
		s.mu.Lock()
		s.rollbackBackgroundGoalRunLocked()
		s.mu.Unlock()
		return ctx.Err()
	}

	// No continuation was scheduled (goal.continuationModes lacks "rpc"):
	// send the objective as a normal prompt so the first turn still runs.
	s.mu.Lock()
	s.goalRun = false
	s.mu.Unlock()
	if err := b.prompt(s, proc, objective); err != nil {
		s.mu.Lock()
		s.rollbackBackgroundGoalRunLocked()
		s.mu.Unlock()
		return err
	}
	return nil
}

// GoalOp runs a goal lifecycle operation other than create: resume, pause or
// drop. Resume may start a continuation turn itself when RPC goal continuation
// is enabled, so it arms the same background goal run as SetGoal.
func (b *Bridge) GoalOp(ctx context.Context, peerID int64, op string) error {
	s := b.session(peerID)
	proc, err := s.waitReady(ctx)
	if err != nil {
		return fmt.Errorf("агент-процесс недоступен: %w", err)
	}
	if proc.done() {
		return fmt.Errorf("агент-процесс недоступен")
	}

	var startCh chan struct{}
	var started bool
	if op == "resume" {
		s.mu.Lock()
		startCh, started = s.beginBackgroundGoalRunLocked()
		s.mu.Unlock()
	}

	resp, err := b.request(s, proc, ctx, "goal", map[string]interface{}{"op": op}, 15*time.Second)
	if err != nil || !resp.Success {
		if started {
			s.mu.Lock()
			s.rollbackBackgroundGoalRunLocked()
			s.mu.Unlock()
		}
		if err != nil {
			return err
		}
		if resp.Error != "" {
			return fmt.Errorf("%s", resp.Error)
		}
		return fmt.Errorf("goal отклонён агентом")
	}

	if op == "resume" && started {
		if b.waitGoalStart(ctx, s, startCh) {
			return nil
		}
		if ctx.Err() != nil {
			s.mu.Lock()
			s.rollbackBackgroundGoalRunLocked()
			s.mu.Unlock()
			return ctx.Err()
		}
		// Resumed but no continuation turn was scheduled: keep the goal
		// active without an open background turn.
		s.mu.Lock()
		s.rollbackBackgroundGoalRunLocked()
		s.mu.Unlock()
	}
	return nil
}

// applyStoredModel re-applies the session's persisted model override after
// the ready handshake. A stale/invalid override is logged and ignored; the
// process keeps the launch-time model rather than failing to start.
func (b *Bridge) applyStoredModel(s *peerSession, proc *process) {
	s.mu.Lock()
	ref := s.model
	s.mu.Unlock()
	if ref == "" || proc == nil || proc.done() {
		return
	}
	parts := strings.SplitN(ref, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		if b.log != nil {
			b.log.WarnLogf("peer %d: ignoring invalid persisted model %q", s.peerID, ref)
		}
		return
	}
	if err := b.setModelOnProcess(context.Background(), s, proc, parts[0], parts[1]); err != nil {
		if b.log != nil {
			b.log.WarnLogf("peer %d: restoring model %q failed: %v", s.peerID, ref, err)
		}
		return
	}
	s.debugf("restored model %q", ref)
}

// request sends a command and waits for its correlated response.
func (b *Bridge) request(s *peerSession, proc *process, ctx context.Context,
	cmdType string, payload map[string]interface{}, timeout time.Duration) (*rpcResponse, error) {
	req := map[string]interface{}{
		"id":   fmt.Sprintf("vk-%d-%s", s.peerID, proc.nextID()),
		"type": cmdType,
	}
	for k, v := range payload {
		req[k] = v
	}
	// The payload may override the correlation id: run_agent passes a
	// pre-generated id the coprocess echoes back as parentToolCallId, so
	// the pending channel must be keyed by the actual wire id (req["id"]),
	// not the default generated above (or the response is dropped and the
	// request times out even though the command was accepted).
	id, _ := req["id"].(string)
	// Register the pending response before writing: a fast local coprocess
	// can answer in the window between write and addPending, and that reply
	// would otherwise be dropped as an unknown id.
	ch := proc.addPending(id)
	if err := proc.write(req); err != nil {
		proc.dropPending(id)
		return nil, err
	}

	effTimeout := timeout
	select {
	case <-ctx.Done():
		proc.dropPending(id)
		return nil, ctx.Err()
	case <-time.After(effTimeout):
		proc.dropPending(id)
		return nil, fmt.Errorf("%s: таймаут %s", cmdType, effTimeout)
	case r := <-ch:
		return &r, nil
	}
}

// process is one omp --mode rpc subprocess.
type process struct {
	peerID  int64
	vkToken string // VK bot token of the owning gateway; empty = inherit env
	log     *logger.Logger

	mu       sync.Mutex
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	br       *bufio.Reader
	doneFlag bool

	readyOnce sync.Once
	readyCh   chan struct{}
	readyErr  error
	readyFlag atomic.Bool

	pendingMu sync.Mutex
	pending   map[string]chan rpcResponse

	eventMu sync.Mutex
	events  chan []byte // raw JSON lines for non-response frames (incl. chunks, handled by pump)

	exitedCh chan struct{}
	// spawnedCh closes when the initial spawn settles: cmd recorded (or
	// spawn failed) — kill() must not act on a half-spawned process.
	spawnedCh chan struct{}

	idCounter atomic.Uint64
}

func newProcess(peerID int64, log *logger.Logger) *process {
	return &process{
		peerID:    peerID,
		log:       log,
		readyCh:   make(chan struct{}),
		pending:   make(map[string]chan rpcResponse),
		events:    make(chan []byte, 1024),
		exitedCh:  make(chan struct{}),
		spawnedCh: make(chan struct{}),
	}
}

func (p *process) nextID() string {
	return fmt.Sprintf("%d", p.idCounter.Add(1))
}

func (p *process) done() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.doneFlag
}

func (p *process) ready() bool { return p.readyFlag.Load() }

func (p *process) markDone() {
	p.mu.Lock()
	if p.doneFlag {
		p.mu.Unlock()
		return
	}
	p.doneFlag = true
	p.mu.Unlock()
	select {
	case <-p.exitedCh:
	default:
		close(p.exitedCh)
	}
	// fail all pending requests
	p.pendingMu.Lock()
	for id, ch := range p.pending {
		close(ch)
		delete(p.pending, id)
	}
	p.pendingMu.Unlock()
	if p.stdin != nil {
		p.stdin.Close()
	}
}

func (p *process) write(frame interface{}) error {
	data, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stdin == nil {
		return fmt.Errorf("agent stdin closed")
	}
	_, err = p.stdin.Write(data)
	return err
}

func (p *process) addPending(id string) <-chan rpcResponse {
	ch := make(chan rpcResponse, 1)
	p.pendingMu.Lock()
	p.pending[id] = ch
	p.pendingMu.Unlock()
	return ch
}

func (p *process) dropPending(id string) {
	p.pendingMu.Lock()
	delete(p.pending, id)
	p.pendingMu.Unlock()
}

// spawn starts the omp subprocess and blocks (in a background goroutine)
// until the ready frame + protocol v2 negotiation complete.
func (p *process) spawn(workdir, resume string, agentCmd, extraArgs []string) error {
	// spawn always returns: Start either fails or succeeds and launches the
	// reader goroutines — so spawnedCh always closes.
	defer close(p.spawnedCh)
	args := spawnArgs(agentCmd, extraArgs, resume, workdir)

	cmd := exec.Command(agentCmd[0], args...)
	cmd.Dir = workdir
	if p.vkToken != "" {
		cmd.Env = append(os.Environ(),
			"VK_TOKEN="+p.vkToken,
			fmt.Sprintf("VK_PEER_ID=%d", p.peerID),
			"VK_GROUP_ID=0", // resolve the community from the token itself
		)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return err
	}

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("spawn omp: %w", err)
	}

	p.mu.Lock()
	p.cmd = cmd
	p.stdin = stdin
	p.br = bufio.NewReaderSize(stdout, 1024*1024)
	p.mu.Unlock()

	go p.readStderr(stderr)
	go p.readLoop()
	go p.waitExit(cmd)

	p.debugf("peer %d: omp spawned (pid %d, cwd %s, resume %q)", p.peerID, cmd.Process.Pid, workdir, resume)
	return nil
}

// spawnArgs assembles the omp CLI args: the configured command, extra args,
// --resume <sessionFile> when given, and --cwd last. The resume file must
// exist on disk: oh-my-pi exits cleanly on an unresolvable resume target,
// which would otherwise loop through the ready-timeout / respawn cycle.
func spawnArgs(agentCmd, extraArgs []string, resume, workdir string) []string {
	args := append(append([]string{}, agentCmd[1:]...), extraArgs...)
	if resume != "" {
		args = append(args, "--resume", resume)
	}
	args = append(args, "--cwd", workdir)
	return args
}

func (p *process) debugf(format string, args ...interface{}) {
	if p.log != nil {
		p.log.DebugLogf("[rpc/peer%d] "+format, append([]interface{}{p.peerID}, args...)...)
	}
}

func (p *process) readStderr(r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	for scanner.Scan() {
		line := scanner.Text()
		p.debugf("stderr: %s", line)
		if p.log != nil {
			p.log.DebugLogf("[omp/peer%d] %s", p.peerID, line)
		}
	}
}

// readLoop consumes JSONL frames from stdout, reassembles v2 chunk frames,
// and routes responses to pending request channels and everything else to
// the session's event channel.
func (p *process) readLoop() {
	decoder := newChunkDecoder(p.debugf)
	for {
		line, err := p.br.ReadBytes('\n')
		if len(line) > 0 {
			p.handleLine(line, decoder)
		}
		if err != nil {
			p.debugf("stdout read stopped: %v", err)
			p.markDone()
			return
		}
	}
}

func (p *process) handleLine(line []byte, decoder *chunkDecoder) {
	payload := strings.TrimSpace(string(line))
	if payload == "" {
		return
	}
	var frame map[string]interface{}
	if err := json.Unmarshal([]byte(payload), &frame); err != nil {
		p.debugf("malformed frame dropped: %.200s", payload)
		return
	}

	// v2 chunk reassembly
	if chunk, ok := frame["type"].(string); ok && chunk == "rpc_chunk" {
		reassembled, err := decoder.push(frame)
		if err != nil {
			p.debugf("chunk reassembly error: %v", err)
			return
		}
		if reassembled == "" {
			return // more chunks expected
		}
		var full map[string]interface{}
		if err := json.Unmarshal([]byte(reassembled), &full); err != nil {
			p.debugf("reassembled frame parse error: %v", err)
			return
		}
		frame = full
		payload = reassembled
	}

	typ, _ := frame["type"].(string)

	if respID, hasID := frame["id"].(string); hasID && typ == "response" {
		p.pendingMu.Lock()
		ch := p.pending[respID]
		delete(p.pending, respID)
		p.pendingMu.Unlock()
		if ch != nil {
			success, _ := frame["success"].(bool)
			r := rpcResponse{ID: respID, Command: strOf(frame["command"]), Success: success}
			if r.Command == "" {
				r.Command = "unknown"
			}
			if errStr, ok := frame["error"].(string); ok {
				r.Error = errStr
			}
			if data, ok := frame["data"]; ok && data != nil {
				if b, err := json.Marshal(data); err == nil {
					r.Data = b
				}
			}
			ch <- r
			if !r.Success {
				p.debugf("response error: %s: %s", r.Command, r.Error)
			}
		}
		return
	}

	// Event frame (ready, agent_start/end, message_update, ...)
	p.debugf("event: %s", typ)
	p.eventMu.Lock()
	evCh := p.events
	p.eventMu.Unlock()
	select {
	case evCh <- []byte(payload):
	default:
		p.debugf("event channel full, dropping %s frame", typ)
	}
}

func (p *process) waitExit(cmd *exec.Cmd) {
	err := cmd.Wait()
	p.debugf("process exited: %v", err)
	p.markDone()
}

// chunkDecoder reassembles protocol v2 rpc_chunk sequences into logical
// JSON frames (base64 payloads concatenated in index order).
type chunkDecoder struct {
	pending *pendingChunks
	logf    func(string, ...interface{})
}

type pendingChunks struct {
	chunkID    string
	count      int
	byteLength int
	nextIndex  int
	chunks     [][]byte
	received   int
}

func newChunkDecoder(logf func(string, ...interface{})) *chunkDecoder {
	return &chunkDecoder{logf: logf}
}

func (d *chunkDecoder) push(frame map[string]interface{}) (string, error) {
	chunkID, _ := frame["chunkId"].(string)
	index := int(toInt64Val(frame["index"]))
	count := int(toInt64Val(frame["count"]))
	byteLength := int(toInt64Val(frame["byteLength"]))
	data, _ := frame["data"].(string)

	decoded, err := base64.StdEncoding.DecodeString(data)
	if err != nil {
		return "", fmt.Errorf("chunk %s: %w", chunkID, err)
	}

	if d.pending == nil {
		if index != 0 {
			return "", fmt.Errorf("chunk %s: sequence must start at index 0", chunkID)
		}
		d.pending = &pendingChunks{chunkID: chunkID, count: count, byteLength: byteLength}
	}
	pd := d.pending
	if pd.chunkID != chunkID || pd.count != count || pd.byteLength != byteLength || pd.nextIndex != index {
		return "", fmt.Errorf("chunk %s: sequence mismatch", chunkID)
	}
	pd.chunks = append(pd.chunks, decoded)
	pd.received += len(decoded)
	pd.nextIndex++
	if pd.nextIndex < pd.count {
		return "", nil
	}
	if pd.received != pd.byteLength {
		return "", fmt.Errorf("chunk %s: length mismatch (%d != %d)", chunkID, pd.received, pd.byteLength)
	}
	d.pending = nil
	var out strings.Builder
	for _, c := range pd.chunks {
		out.Write(c)
	}
	return out.String(), nil
}

func toInt64Val(v interface{}) int64 {
	switch n := v.(type) {
	case float64:
		return int64(n)
	case int:
		return int64(n)
	}
	return 0
}

func strOf(v interface{}) string {
	s, _ := v.(string)
	return s
}

// rpcResponse is a correlated command response.
type rpcResponse struct {
	ID      string
	Command string
	Success bool
	Error   string
	Data    []byte
}

// rpcModel mirrors the RPC Model shape (subset we display).
type rpcModel struct {
	Provider  string `json:"provider"`
	ID        string `json:"id"`
	Name      string `json:"name"`
	Thinking  bool   `json:"reasoning"`
	HasVision bool   `json:"hasVision"`
	HasTools  bool   `json:"hasTools"`
}

type rpcContextUsage struct {
	Tokens        int     `json:"tokens"`
	ContextWindow int     `json:"contextWindow"`
	Percent       float64 `json:"percent"`
}

// rpcSessionState mirrors get_state's data payload (subset we display).
type rpcSessionState struct {
	Model           *rpcModel        `json:"model"`
	ThinkingLevel   string           `json:"thinkingLevel"`
	IsStreaming     bool             `json:"isStreaming"`
	SessionID       string           `json:"sessionId"`
	SessionFile     string           `json:"sessionFile"`
	MessageCount    int              `json:"messageCount"`
	QueuedMessages  int              `json:"queuedMessageCount"`
	TokensPerSecond *float64         `json:"tokensPerSecond"`
	ContextUsage    *rpcContextUsage `json:"contextUsage"`
}
