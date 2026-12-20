package main

import "strings"

// Retain only recognized receipt shapes in the bounded recent window.
// The full logs travel only with an individual transaction lookup.
type observation struct {
	ID     string     `json:"id"`
	Height uint64     `json:"height"`
	Log    receiptLog `json:"log"`
}

const transferTopic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
const operationTopic = "0x49628fd1471006c1482da88028e9ce4dbb080b815c9b0344d39e5a8e6ec1419f"

func eventStart(l receiptLog) int {
	if len(l.Topics) < 3 || len(l.Topics) > 4 {
		return 0
	}
	switch l.Topics[0] {
	case transferTopic, "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925", "0x17307eab39ab6107e8899845ad3d59bd9653f200f220920489ca2b5937696c31":
		return 1
	case "0xc3d58168c5ae7397731d063d5bbf3d657854427343f4c083240f7aacaa2d0f62", "0x4a39dc06d4c0dbc64b70af90fd698a233a518aa5d07e595d983b8c0526c8f7fb", operationTopic:
		if len(l.Topics) == 4 {
			return 2
		}
	}
	return 0
}
func addressEvents(window []*Block, address string) ([]observation, bool) {
	topic := "0x" + strings.Repeat("0", 24) + address[2:]
	events := []observation{}
	bytes := 0
	for _, b := range window {
		for _, e := range b.events {
			i := eventStart(e.Log)
			if i > 0 && (e.Log.Address == address || e.Log.Topics[i] == topic || e.Log.Topics[i+1] == topic) {
				bytes += len(e.Log.Data)
				if len(events) >= 100 || bytes > 256<<10 {
					return events, true
				}
				events = append(events, e)
			}
		}
	}
	return events, false
}
