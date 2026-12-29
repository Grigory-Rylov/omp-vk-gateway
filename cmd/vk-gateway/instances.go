package main

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"

	"omp-vk-gateway/pkg/agent"
	"omp-vk-gateway/pkg/vk"
)

// instanceRuntime is one agent chat pair with its own omp bridge (and thus
// its own omp --mode rpc subprocess, session and state directory).
type instanceRuntime struct {
	inst   vk.Instance
	bridge *agent.Bridge
}

// instanceRouter implements vk.AgentBackend by dispatching every call to the
// bridge of the instance that owns the peer (the agent chat peer).
type instanceRouter struct {
	bridges map[int64]*agent.Bridge
}

func newInstanceRouter(runtimes []instanceRuntime) *instanceRouter {
	bridges := make(map[int64]*agent.Bridge, len(runtimes))
	for _, rt := range runtimes {
		bridges[rt.inst.PeerID] = rt.bridge
	}
	return &instanceRouter{bridges: bridges}
}

func (r *instanceRouter) bridgeFor(peerID int64) (*agent.Bridge, error) {
	bridge, ok := r.bridges[peerID]
	if !ok {
		return nil, fmt.Errorf("unknown peer %d", peerID)
	}
	return bridge, nil
}

func (r *instanceRouter) EnsureSession(peerID int64) {
	if bridge, ok := r.bridges[peerID]; ok {
		bridge.EnsureSession(peerID)
	}
}

func (r *instanceRouter) ProcessMessage(ctx context.Context, message string, peerID int64) (string, error) {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return "", err
	}
	return bridge.ProcessMessage(ctx, message, peerID)
}

func (r *instanceRouter) ProcessMessageSilent(ctx context.Context, message string, peerID int64) (string, error) {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return "", err
	}
	return bridge.ProcessMessageSilent(ctx, message, peerID)
}

func (r *instanceRouter) RunAgent(ctx context.Context, agentName, task string, peerID int64) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.RunAgent(ctx, agentName, task, peerID)
}

func (r *instanceRouter) ResetSession(ctx context.Context, peerID int64, workdir string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.ResetSession(ctx, peerID, workdir)
}

func (r *instanceRouter) SaveSession(peerID int64, alias string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.SaveSession(peerID, alias)
}

func (r *instanceRouter) SwitchSession(ctx context.Context, peerID int64, alias string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.SwitchSession(ctx, peerID, alias)
}

func (r *instanceRouter) NewSessionNamed(ctx context.Context, peerID int64, alias, workdir string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.NewSessionNamed(ctx, peerID, alias, workdir)
}

func (r *instanceRouter) DeleteSession(ctx context.Context, peerID int64, alias string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.DeleteSession(ctx, peerID, alias)
}

func (r *instanceRouter) ListSessions(peerID int64) (string, error) {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return "", err
	}
	return bridge.ListSessions(peerID)
}

func (r *instanceRouter) ListSessionAliases(peerID int64) ([]string, string, error) {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return nil, "", err
	}
	return bridge.ListSessionAliases(peerID)
}

func (r *instanceRouter) Status(ctx context.Context, peerID int64) (string, error) {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return "", err
	}
	return bridge.Status(ctx, peerID)
}

func (r *instanceRouter) Models(ctx context.Context, peerID int64) ([]vk.ModelRef, string, error) {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return nil, "", err
	}
	return bridge.Models(ctx, peerID)
}

func (r *instanceRouter) SetModel(ctx context.Context, peerID int64, ref string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.SetModel(ctx, peerID, ref)
}

func (r *instanceRouter) SetGoal(ctx context.Context, peerID int64, objective string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.SetGoal(ctx, peerID, objective)
}

func (r *instanceRouter) GoalOp(ctx context.Context, peerID int64, op string) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.GoalOp(ctx, peerID, op)
}

func (r *instanceRouter) SteerText(ctx context.Context, message string, peerID int64) error {
	bridge, err := r.bridgeFor(peerID)
	if err != nil {
		return err
	}
	return bridge.SteerText(ctx, message, peerID)
}

func (r *instanceRouter) Abort(peerID int64) {
	if bridge, ok := r.bridges[peerID]; ok {
		bridge.Abort(peerID)
	}
}

func (r *instanceRouter) AbortAll() {
	for _, bridge := range r.bridges {
		bridge.AbortAll()
	}
}

func (r *instanceRouter) IsStreaming(peerID int64) bool {
	if bridge, ok := r.bridges[peerID]; ok {
		return bridge.IsStreaming(peerID)
	}
	return false
}

func (r *instanceRouter) WorkingDir(peerID int64) string {
	if bridge, ok := r.bridges[peerID]; ok {
		return bridge.WorkingDir(peerID)
	}
	return ""
}

func (r *instanceRouter) SetThinkingCallback(fn func(peerID int64, line string) error) {
	for _, bridge := range r.bridges {
		bridge.SetThinkingCallback(fn)
	}
}

func (r *instanceRouter) SetRunAgentResultCallback(fn func(peerID int64, text string) error) {
	for _, bridge := range r.bridges {
		bridge.SetRunAgentResultCallback(fn)
	}
}

func (r *instanceRouter) CloseAll() {
	for _, bridge := range r.bridges {
		bridge.CloseAll()
	}
}

// legacyStatePeerID is the first agent chat of the standard chat layout
// (2000000001 widgets, 2000000002 first chat, ...). It keeps the legacy
// debug/ state directory so its existing session survives the migration to
// multi-instance mode; every other instance gets its own
// debug/instances/<peerID>/ directory.
const legacyStatePeerID int64 = 2000000002

func instanceStateDir(workdir string, instances []vk.Instance, inst vk.Instance) string {
	base := filepath.Join(workdir, "debug")
	if inst.PeerID == legacyStatePeerID {
		return base
	}
	return filepath.Join(base, "instances", strconv.FormatInt(inst.PeerID, 10))
}
