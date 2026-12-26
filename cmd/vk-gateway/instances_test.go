package main

import (
	"testing"

	"omp-vk-gateway/pkg/vk"
)

func TestInstanceStateDirIsolation(t *testing.T) {
	instances := []vk.Instance{
		{ID: 1, PeerID: 2000000002, ThinkingPeerID: 2000000003},
		{ID: 2, PeerID: 2000000004, ThinkingPeerID: 2000000005},
	}
	first := instanceStateDir("/w", instances, instances[0])
	second := instanceStateDir("/w", instances, instances[1])
	if first != "/w/debug" {
		t.Fatalf("first instance state dir = %q, want /w/debug", first)
	}
	if second != "/w/debug/instances/2000000004" {
		t.Fatalf("second instance state dir = %q, want /w/debug/instances/2000000004", second)
	}
	if first == second {
		t.Fatal("instances must not share a state directory")
	}
}
