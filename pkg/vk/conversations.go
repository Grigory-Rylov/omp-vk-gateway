package vk

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Conversation is one entry of messages.getConversations.
type Conversation struct {
	PeerID int64
	Type   string // chat | user | group
	Title  string
}

// Instance is one agent chat pair of the bot's community: the chat the agent
// talks in and the reasoning chat its thinking/tool lines are mirrored to.
type Instance struct {
	ID             int
	PeerID         int64 // agent chat
	ThinkingPeerID int64 // reasoning chat; 0 when the pair has no reasoning chat
	Title          string
	ThinkingTitle  string
}

// GetConversations lists the bot's conversations (group chats and DMs).
func (c *BotClient) GetConversations(count int) ([]Conversation, error) {
	if count <= 0 {
		count = 200
	}
	params := map[string]interface{}{
		"count": count,
	}
	responseBody, err := c.doRequestGET("messages.getConversations", params)
	if err != nil {
		return nil, err
	}

	var response struct {
		Response struct {
			Items []struct {
				Conversation struct {
					Peer struct {
						ID   int64  `json:"id"`
						Type string `json:"type"`
					} `json:"peer"`
					ChatSettings struct {
						Title string `json:"title"`
					} `json:"chat_settings"`
				} `json:"conversation"`
			} `json:"items"`
		} `json:"response"`
	}
	if err := json.Unmarshal(responseBody, &response); err != nil {
		return nil, fmt.Errorf("failed to parse messages.getConversations: %w", err)
	}

	result := make([]Conversation, 0, len(response.Response.Items))
	for _, item := range response.Response.Items {
		conv := item.Conversation
		if conv.Peer.ID == 0 {
			continue
		}
		result = append(result, Conversation{
			PeerID: conv.Peer.ID,
			Type:   conv.Peer.Type,
			Title:  conv.ChatSettings.Title,
		})
	}
	return result, nil
}

// DiscoverInstances fetches the bot's conversations and derives the agent
// instances: one per agent chat, with its paired reasoning chat. The service
// chat (servicePeerID) is not an agent chat and never becomes an instance.
func DiscoverInstances(client *BotClient, servicePeerID int64) ([]Instance, error) {
	convs, err := client.GetConversations(200)
	if err != nil {
		return nil, err
	}
	return instancesFromConversations(convs, servicePeerID), nil
}

var ompChatTitleRe = regexp.MustCompile(`(?i)^omp#\s*(\d+)\s+(chat|reasoning)$`)

// instancesFromConversations pairs the bot's group chats into instances.
//
// Primary mapping is by chat title: "omp#<n> chat" is the agent chat and
// "omp#<n> reasoning" its reasoning chat. When no titled pairs exist (e.g.
// titles were renamed), consecutive group chats in ascending peer order are
// paired instead. The service chat is always excluded, so N bot chats yield
// K = (N - 1) / 2 instances.
func instancesFromConversations(convs []Conversation, servicePeerID int64) []Instance {
	chats := make([]Conversation, 0, len(convs))
	for _, conv := range convs {
		if conv.Type != "chat" || conv.PeerID < 2000000000 || conv.PeerID == servicePeerID {
			continue
		}
		chats = append(chats, conv)
	}

	type titledPair struct {
		chat      *Conversation
		reasoning *Conversation
	}
	byNumber := make(map[int]*titledPair)
	for i := range chats {
		conv := &chats[i]
		m := ompChatTitleRe.FindStringSubmatch(strings.TrimSpace(conv.Title))
		if m == nil {
			continue
		}
		number, err := strconv.Atoi(m[1])
		if err != nil || number <= 0 {
			continue
		}
		pair := byNumber[number]
		if pair == nil {
			pair = &titledPair{}
			byNumber[number] = pair
		}
		switch strings.ToLower(m[2]) {
		case "chat":
			pair.chat = conv
		case "reasoning":
			pair.reasoning = conv
		}
	}

	var instances []Instance
	for number, pair := range byNumber {
		if pair.chat == nil {
			continue
		}
		inst := Instance{
			ID:     number,
			PeerID: pair.chat.PeerID,
			Title:  pair.chat.Title,
		}
		if pair.reasoning != nil {
			inst.ThinkingPeerID = pair.reasoning.PeerID
			inst.ThinkingTitle = pair.reasoning.Title
		}
		instances = append(instances, inst)
	}
	if len(instances) > 0 {
		sort.Slice(instances, func(i, j int) bool { return instances[i].ID < instances[j].ID })
		return instances
	}

	sort.Slice(chats, func(i, j int) bool { return chats[i].PeerID < chats[j].PeerID })
	for i := 0; i+1 < len(chats); i += 2 {
		instances = append(instances, Instance{
			ID:             len(instances) + 1,
			PeerID:         chats[i].PeerID,
			ThinkingPeerID: chats[i+1].PeerID,
			Title:          chats[i].Title,
			ThinkingTitle:  chats[i+1].Title,
		})
	}
	return instances
}
