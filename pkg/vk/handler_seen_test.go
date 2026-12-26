package vk

import "testing"

func TestMarkMessageSeenDedupsAcrossLongPollAndHistory(t *testing.T) {
	h := NewBotHandler(nil, &recordingBackend{}, nil, 2000000003, 0, "", nil)

	longPoll := parseMessageNewUpdate(map[string]interface{}{
		"message": map[string]interface{}{
			"id":                      float64(53378),
			"peer_id":                 float64(2000000003),
			"from":                    float64(5156890),
			"out":                     float64(0),
			"conversation_message_id": float64(37),
			"text":                    "dup",
		},
	})
	history := parseMessageObject(map[string]interface{}{
		"id":                      float64(53378),
		"peer_id":                 float64(2000000003),
		"from_id":                 float64(5156890),
		"out":                     float64(0),
		"conversation_message_id": float64(37),
		"text":                    "dup",
	})
	if longPoll.FromID != 5156890 {
		t.Fatalf("long-poll FromID = %d, want 5156890", longPoll.FromID)
	}
	if !h.markMessageSeen(longPoll) {
		t.Fatal("first delivery must be marked seen")
	}
	if h.markMessageSeen(history) {
		t.Fatal("history delivery of the same cmid must be deduped")
	}
}
