package main

import (
	"os"
	"path/filepath"
	"testing"
)

// TestLoadConfigGputempsPath checks the config-only wiring for the optional
// gputemps helper: the field is read from config.json and defaults to empty
// (extra temperatures disabled) without any environment variable.
func TestLoadConfigGputempsPath(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, []byte(`{"token_vk":"test","gputemps_path":"~/tools/gputemps"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GputempsPath != "~/tools/gputemps" {
		t.Fatalf("gputemps_path = %q, want ~/tools/gputemps", cfg.GputempsPath)
	}

	if err := os.WriteFile(path, []byte(`{"token_vk":"test"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GputempsPath != "" {
		t.Fatalf("omitted gputemps_path = %q, want empty", cfg.GputempsPath)
	}
}

func TestLoadConfigLocalOverlay(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.json")
	if err := os.WriteFile(path, []byte(`{"token_vk":"base","peer_id":2000000001,"thinking_peer_id":2000000002}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.local.json"), []byte(`{"token_vk":"local","peer_id":2000000003,"thinking_peer_id":0}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TokenVK != "local" || cfg.PeerID != 2000000003 || cfg.ThinkingPeerID != 0 {
		t.Fatalf("local overlay not applied: token=%q peer=%d thinking=%d", cfg.TokenVK, cfg.PeerID, cfg.ThinkingPeerID)
	}
}
