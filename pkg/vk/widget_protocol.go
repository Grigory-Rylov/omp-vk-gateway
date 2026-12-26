package vk

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Compact widget protocol carried as JSON text in the service chat (peer 2000000001).
//
//	{"i":"w1-ab12cd34","t":"q","q":"q1","d":{"method":"get","args":{}}}
//
// i = widget id (w<instance>-<random>), t = type (q query, a answer, e event,
// x error), q = query id, d = data object. The instance prefix lets every
// gateway sharing the community token know whether the request belongs to it.
const (
	WidgetTypeQuery  = "q"
	WidgetTypeAnswer = "a"
	WidgetTypeEvent  = "e"
	WidgetTypeError  = "x"
)

type WidgetMessage struct {
	I string          `json:"i"`
	T string          `json:"t"`
	Q string          `json:"q,omitempty"`
	D json.RawMessage `json:"d,omitempty"`
}

func ParseWidgetMessage(text string) (*WidgetMessage, error) {
	trimmed := strings.TrimSpace(text)
	if !strings.HasPrefix(trimmed, "{") {
		return nil, fmt.Errorf("widget message is not JSON")
	}
	var msg WidgetMessage
	if err := json.Unmarshal([]byte(trimmed), &msg); err != nil {
		return nil, fmt.Errorf("parse widget message: %w", err)
	}
	if msg.I == "" {
		return nil, fmt.Errorf("widget message has no widget id (i)")
	}
	if msg.T == "" {
		return nil, fmt.Errorf("widget message has no type (t)")
	}
	if len(msg.D) > 0 {
		var obj map[string]interface{}
		if err := json.Unmarshal(msg.D, &obj); err != nil {
			return nil, fmt.Errorf("widget data (d) is not an object: %w", err)
		}
	}
	return &msg, nil
}

func (m WidgetMessage) JSON() (string, error) {
	data, err := json.Marshal(m)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// WidgetInstance returns the OMP instance number encoded in a widget id
// (w1-abcd -> 1). It returns 0 when the id has no instance prefix.
func WidgetInstance(widgetID string) int {
	if len(widgetID) < 3 || widgetID[0] != 'w' {
		return 0
	}
	dash := strings.IndexByte(widgetID[1:], '-')
	if dash <= 0 {
		return 0
	}
	n, err := strconv.Atoi(widgetID[1 : 1+dash])
	if err != nil || n <= 0 {
		return 0
	}
	return n
}
