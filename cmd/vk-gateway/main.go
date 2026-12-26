// Command vk-gateway bridges VK messages to oh-my-pi agent processes.
//
// One `omp --mode rpc` subprocess is spawned per VK peer (lazily, on first
// contact). The long-poll loop, command handling, and thinking mirroring live
// in pkg/vk; the agent subprocess lifecycle lives in pkg/agent.
//
// Configuration: config.json next to the binary (or in the working
// directory, or $HOME/.config/omp-vk-gateway/config.json).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"omp-vk-gateway/pkg/agent"
	"omp-vk-gateway/pkg/buildinfo"
	"omp-vk-gateway/pkg/gpu"
	"omp-vk-gateway/pkg/logger"
	"omp-vk-gateway/pkg/vk"
)

// config is the gateway configuration (config.json).
type config struct {
	TokenVK              string       `json:"token_vk"`
	TokenVKUser          string       `json:"token_vk_user"`
	PeerID               int64        `json:"peer_id"`
	ThinkingPeerID       int64        `json:"thinking_peer_id"`
	ServicePeerID        int64        `json:"service_peer_id"`
	Workdir              string       `json:"workdir"`
	Model                string       `json:"model"`
	ThinkingLevel        string       `json:"thinking_level"`
	ApprovalMode         string       `json:"approval_mode"`
	Debug                bool         `json:"debug"`
	LogFile              string       `json:"log_file"`
	GputempsPath         string       `json:"gputemps_path"`
	AgentCmd             []string     `json:"agent_cmd"`
	ExtraArgs            []string     `json:"extra_args"`
	AgentNames           []string     `json:"agent_names"`
	SubagentSubscription string       `json:"subagent_subscription"`
	Triggers             []vk.Trigger `json:"triggers"`
}

// Version is the release label; the exact build time is stamped by
// build.sh via -ldflags into pkg/buildinfo.BuildTime.
var Version = "dev"

func loadConfig(candidates ...string) (*config, error) {
	for _, path := range candidates {
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var cfg config
		if err := json.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		localPath := filepath.Join(filepath.Dir(path), "config.local.json")
		if localData, err := os.ReadFile(localPath); err == nil {
			if err := json.Unmarshal(localData, &cfg); err != nil {
				return nil, fmt.Errorf("%s: %w", localPath, err)
			}
		}
		return &cfg, nil
	}
	return nil, fmt.Errorf("config.json not found (looked in: %v)", candidates)
}

func main() {
	debugFlag := flag.Bool("d", false, "Enable debug mode")
	flag.Parse()

	// Config search order: CWD, next to the binary, user config dir.
	cwd, _ := os.Getwd()
	candidates := []string{
		filepath.Join(cwd, "config.json"),
	}
	if exe, err := os.Executable(); err == nil {
		candidates = append(candidates, filepath.Join(filepath.Dir(exe), "config.json"))
	}
	if home, err := os.UserHomeDir(); err == nil {
		candidates = append(candidates, filepath.Join(home, ".config", "omp-vk-gateway", "config.json"))
	}
	cfg, err := loadConfig(candidates...)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Error loading config:", err)
		os.Exit(1)
	}
	if cfg.TokenVK == "" {
		fmt.Fprintln(os.Stderr, "Error: config.json must set token_vk")
		os.Exit(1)
	}
	gpu.SetGputempsPath(cfg.GputempsPath)

	debug := cfg.Debug || *debugFlag
	logFile := cfg.LogFile
	if logFile == "" {
		logFile = "debug/gateway.log"
	}
	log := logger.New("gateway", debug, logFile)
	log.InfoLogf("VK Bot Gateway v%s (build %s, oh-my-pi backend) starting...", Version, buildinfo.HumanReadable())

	if cfg.AgentCmd == nil || len(cfg.AgentCmd) == 0 {
		cfg.AgentCmd = []string{defaultOMPPath()}
	}
	if len(cfg.AgentCmd) == 1 && !containsArg(cfg.AgentCmd, "--mode") {
		cfg.AgentCmd = append(cfg.AgentCmd, "--mode", "rpc")
	}

	extraArgs := append([]string{}, cfg.ExtraArgs...)
	if cfg.Model != "" {
		extraArgs = append(extraArgs, "--model", cfg.Model)
	}
	if cfg.ThinkingLevel != "" {
		extraArgs = append(extraArgs, "--thinking", cfg.ThinkingLevel)
	}
	if cfg.ApprovalMode != "" {
		extraArgs = append(extraArgs, "--approval-mode", cfg.ApprovalMode)
	}

	workdir := cfg.Workdir
	if workdir == "" {
		workdir = cwd
	}
	log.InfoLogf("Default workdir: %s", workdir)
	log.InfoLogf("Agent command: %v %v", cfg.AgentCmd, extraArgs)

	vkClient := vk.NewBotClient(cfg.TokenVK)
	if cfg.TokenVKUser != "" {
		vkClient.SetUserToken(cfg.TokenVKUser)
		log.InfoLogf("User token configured: private videos.get enabled")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		log.InfoLog("Shutting down...")
		cancel()
	}()

	servicePeerID := cfg.ServicePeerID
	if servicePeerID <= 0 {
		servicePeerID = 2000000001
	}

	instances, err := discoverInstances(ctx, vkClient, servicePeerID, log)
	if err != nil {
		log.InfoLog("Gateway stopped")
		return
	}
	log.InfoLogf("Discovered %d agent chat(s) (service chat %d)", len(instances), servicePeerID)
	thinkingByChat := make(map[int64]int64, len(instances))
	for _, inst := range instances {
		thinkingByChat[inst.PeerID] = inst.ThinkingPeerID
		log.InfoLogf("Instance %d: chat %d, reasoning %d (%s)", inst.ID, inst.PeerID, inst.ThinkingPeerID, inst.Title)
	}

	runtimes := make([]instanceRuntime, 0, len(instances))
	for _, inst := range instances {
		bridge := agent.NewBridge(cfg.AgentCmd, extraArgs, log)
		bridge.SetSubagentSubscription(cfg.SubagentSubscription)
		bridge.SetVkToken(cfg.TokenVK)
		// Per-instance state (session id/file, in-flight run_agent
		// descriptors) so a restart resumes each chat's own session and
		// instances never overwrite each other's state.
		stateDir := instanceStateDir(workdir, instances, inst)
		bridge.SetStateDir(stateDir)
		bridge.SetSessionDir(filepath.Join(stateDir, "sessions"))

		bridge.SetThinkingCallback(func(peerID int64, line string) error {
			target := thinkingByChat[peerID]
			if target <= 0 {
				return nil
			}
			if _, err := vkClient.SendThinking(target, line); err != nil {
				log.WarnLogf("Failed to mirror thinking to peer %d: %v", target, err)
			}
			return nil
		})
		bridge.SetTextCallback(func(peerID int64, text string) error {
			if _, err := vkClient.SendMessage(peerID, text); err != nil {
				log.WarnLogf("Failed to deliver assistant text to peer %d: %v", peerID, err)
				return err
			}
			return nil
		})
		bridge.SetRunAgentResultCallback(func(peerID int64, text string) error {
			if text == "" {
				return nil
			}
			target := thinkingByChat[peerID]
			if target > 0 {
				text = vk.SanitizeMentionAll(text)
			} else {
				target = peerID
			}
			if _, err := vkClient.SendMessage(target, text); err != nil {
				log.WarnLogf("Failed to deliver run_agent result to peer %d: %v", target, err)
				return err
			}
			return nil
		})
		bridge.SetReRunResultCallback(func(peerID int64, text string) error {
			if text == "" {
				return nil
			}
			if _, err := vkClient.SendMessage(peerID, text); err != nil {
				log.WarnLogf("Failed to deliver re-run result to peer %d: %v", peerID, err)
				return err
			}
			return nil
		})
		runtimes = append(runtimes, instanceRuntime{inst: inst, bridge: bridge})
	}

	router := newInstanceRouter(runtimes)
	handler := vk.NewBotHandler(vkClient, router, log, 0, 0, workdir, cfg.Triggers)
	handler.SetInstances(instances)
	handler.SetServicePeerID(servicePeerID)
	handler.SetAttachmentsDir(filepath.Join(workdir, "attachments"))
	handler.SetStateDir(filepath.Join(workdir, "debug"))
	if len(cfg.AgentNames) > 0 {
		handler.SetAgentNames(cfg.AgentNames)
	}

	// Restart survival: resume each instance's persisted session and
	// re-issue interrupted work, then bring every instance's omp subprocess
	// up so all agent chats are live from startup.
	for _, rt := range runtimes {
		rt.bridge.ResumePeers()
	}
	for _, rt := range runtimes {
		rt.bridge.EnsureSession(rt.inst.PeerID)
	}

	for _, rt := range runtimes {
		// The peer's active session may run in a directory the user picked
		// with /new or /cd; the banner must show that, not the gateway default.
		wd := rt.bridge.WorkingDir(rt.inst.PeerID)
		if wd == "" {
			wd = workdir
		}
		startMsg := fmt.Sprintf("🤖 VK Gateway v%s (build %s, oh-my-pi) запущен.\n"+
			"Рабочая директория: %s\n"+
			"Напишите /help для списка команд.", Version, buildinfo.HumanReadable(), wd)
		if _, err := vkClient.SendMessageWithKeyboard(rt.inst.PeerID, startMsg, vk.CreateCommandKeyboard()); err != nil {
			log.WarnLogf("Failed to send startup message to peer %d: %v", rt.inst.PeerID, err)
		}
	}

	log.InfoLog("Starting VK Bot Handler...")
	if err := handler.Start(ctx); err != nil {
		log.ErrorLogf("Handler stopped: %v", err)
	}

	// Graceful shutdown: stop all agent subprocesses.
	router.CloseAll()
	log.InfoLog("Gateway stopped")
}

// discoverInstances fetches the bot's chats and derives the agent instances.
// VK may be temporarily unreachable at startup, so the discovery retries
// until it succeeds or the gateway is shut down.
func discoverInstances(ctx context.Context, client *vk.BotClient, servicePeerID int64, log *logger.Logger) ([]vk.Instance, error) {
	for {
		instances, err := vk.DiscoverInstances(client, servicePeerID)
		if err == nil {
			return instances, nil
		}
		log.WarnLogf("Failed to discover bot chats: %v", err)
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

func defaultOMPPath() string {
	if home, err := os.UserHomeDir(); err == nil {
		return filepath.Join(home, ".bun", "bin", "omp")
	}
	return "omp"
}

func containsArg(args []string, target string) bool {
	for _, a := range args {
		if a == target {
			return true
		}
	}
	return false
}
