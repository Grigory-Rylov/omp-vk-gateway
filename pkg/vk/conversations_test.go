package vk

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func nineChatConversations(withTitles bool) []Conversation {
	convs := []Conversation{
		{PeerID: 2000000001, Type: "chat"},
		{PeerID: 2000000002, Type: "chat"},
		{PeerID: 2000000003, Type: "chat"},
		{PeerID: 2000000004, Type: "chat"},
		{PeerID: 2000000005, Type: "chat"},
		{PeerID: 2000000006, Type: "chat"},
		{PeerID: 2000000008, Type: "chat"},
		{PeerID: 2000000010, Type: "chat"},
		{PeerID: 2000000011, Type: "chat"},
		{PeerID: 5156890, Type: "user"},
	}
	if withTitles {
		convs[0].Title = "widgets"
		convs[1].Title = "omp#1 chat"
		convs[2].Title = "omp#1 reasoning"
		convs[3].Title = "omp#2 chat"
		convs[4].Title = "omp#2 reasoning"
		convs[5].Title = "omp#3 chat"
		convs[6].Title = "omp#3 reasoning"
		convs[7].Title = "omp#4 chat"
		convs[8].Title = "omp#4 reasoning"
	}
	return convs
}

func TestInstancesFromConversationsByTitle(t *testing.T) {
	got := instancesFromConversations(nineChatConversations(true), 2000000001)
	if len(got) != 4 {
		t.Fatalf("instances = %d, want 4 = (9-1)/2: %+v", len(got), got)
	}
	want := []Instance{
		{ID: 1, PeerID: 2000000002, ThinkingPeerID: 2000000003},
		{ID: 2, PeerID: 2000000004, ThinkingPeerID: 2000000005},
		{ID: 3, PeerID: 2000000006, ThinkingPeerID: 2000000008},
		{ID: 4, PeerID: 2000000010, ThinkingPeerID: 2000000011},
	}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].PeerID != want[i].PeerID || got[i].ThinkingPeerID != want[i].ThinkingPeerID {
			t.Errorf("instance[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestInstancesFromConversationsFallbackPairsByPeerOrder(t *testing.T) {
	got := instancesFromConversations(nineChatConversations(false), 2000000001)
	if len(got) != 4 {
		t.Fatalf("instances = %d, want 4: %+v", len(got), got)
	}
	want := []Instance{
		{ID: 1, PeerID: 2000000002, ThinkingPeerID: 2000000003},
		{ID: 2, PeerID: 2000000004, ThinkingPeerID: 2000000005},
		{ID: 3, PeerID: 2000000006, ThinkingPeerID: 2000000008},
		{ID: 4, PeerID: 2000000010, ThinkingPeerID: 2000000011},
	}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].PeerID != want[i].PeerID || got[i].ThinkingPeerID != want[i].ThinkingPeerID {
			t.Errorf("instance[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestGetConversationsParsesChats(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "messages.getConversations") {
			t.Errorf("unexpected method %q", r.URL.Path)
			return
		}
		fmt.Fprint(w, `{"response":{"count":3,"items":[`+
			`{"conversation":{"peer":{"id":2000000001,"type":"chat"},"chat_settings":{"title":"widgets"}}},`+
			`{"conversation":{"peer":{"id":2000000002,"type":"chat"},"chat_settings":{"title":"omp#1 chat"}}},`+
			`{"conversation":{"peer":{"id":5156890,"type":"user"}}}`+
			`]}}`)
	}))
	defer srv.Close()

	c := NewBotClient("test-token")
	c.baseURL = srv.URL + "/"

	convs, err := c.GetConversations(200)
	if err != nil {
		t.Fatalf("GetConversations: %v", err)
	}
	if len(convs) != 3 {
		t.Fatalf("conversations = %d, want 3: %+v", len(convs), convs)
	}
	if convs[0].PeerID != 2000000001 || convs[0].Type != "chat" || convs[0].Title != "widgets" {
		t.Errorf("convs[0] = %+v", convs[0])
	}
	if convs[1].PeerID != 2000000002 || convs[1].Title != "omp#1 chat" {
		t.Errorf("convs[1] = %+v", convs[1])
	}
	if convs[2].PeerID != 5156890 || convs[2].Type != "user" {
		t.Errorf("convs[2] = %+v", convs[2])
	}
}
