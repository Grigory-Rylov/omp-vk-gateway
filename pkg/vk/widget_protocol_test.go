package vk

import (
	"encoding/json"
	"testing"
)

func TestParseCompactWidgetQuery(t *testing.T) {
	msg, err := ParseWidgetMessage(`{"i":"w2-ab12","t":"q","q":"q1","d":{"method":"get","args":{"n":1}}}`)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if msg.I != "w2-ab12" || msg.T != WidgetTypeQuery || msg.Q != "q1" {
		t.Fatalf("unexpected message: %+v", msg)
	}
	var data map[string]interface{}
	if err := json.Unmarshal(msg.D, &data); err != nil {
		t.Fatalf("data: %v", err)
	}
	if data["method"] != "get" {
		t.Fatalf("data method = %v", data["method"])
	}
}

func TestParseWidgetMessageRejectsNonObjectData(t *testing.T) {
	if _, err := ParseWidgetMessage(`{"i":"w1-a","t":"q","d":[1,2]}`); err == nil {
		t.Fatal("expected non-object data to fail")
	}
}

func TestWidgetInstance(t *testing.T) {
	cases := map[string]int{
		"w1-abcd":   1,
		"w4-9f8e":   4,
		"w12-x":     12,
		"plain-id":  0,
		"w-abcd":    0,
		"w0-abcd":   0,
		"w1-abcd-x": 1,
	}
	for id, want := range cases {
		if got := WidgetInstance(id); got != want {
			t.Errorf("WidgetInstance(%q) = %d, want %d", id, got, want)
		}
	}
}
