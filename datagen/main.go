// datagen/main.go
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	jsoniter "github.com/json-iterator/go"
)

// This is our complex, deeply nested structure
type EventData struct {
	EventID   string    `json:"event_id"`
	Timestamp time.Time `json:"timestamp"`
	Metadata  Metadata  `json:"metadata"`
	Payload   Payload   `json:"payload"`
}

type Metadata struct {
	SourceID   string `json:"source_id"`
	UserAgent  string `json:"user_agent"`
	SourceType string `json:"source_type"`
}

type Payload struct {
	ChatData     ChatData       `json:"chat_data"`
	Padding      string         `json:"padding"` // Used to add bulk
	AnalyticsBlob AnalyticsBlob `json:"analytics_blob"`
}

type ChatData struct {
	RoomID       string         `json:"room_id"`
	Participants []Participant  `json:"participants"`
	RollingIV    []RollingEvent `json:"rolling_iv"` // This is your "list of..."
}

type Participant struct {
	ID   int    `json:"id"`
	Name string `json:"name"`
}

// This is your "list of array"
type RollingEvent struct {
	IvID      string      `json:"iv_id"`
	IvType    string      `json:"iv_type"`
	SubEvents []SubEvent `json:"sub_events"` // The inner array
}

type SubEvent struct {
	Ts  uint64 `json:"ts"`
	Msg string `json:"msg"`
}

type AnalyticsBlob struct {
	FeatureA bool `json:"feature_a"`
	FeatureB bool `json:"feature_b"`
	Score    float64 `json:"score"`
}


func generateBaseEvent() *EventData {
	return &EventData{
		EventID:   uuid.New().String(),
		Timestamp: time.Now(),
		Metadata: Metadata{
			SourceID:   "server-01",
			UserAgent:  "Mozilla/5.0 (Windows NT 10.0; Win64; x64) ...",
			SourceType: "web-client",
		},
		Payload: Payload{
			ChatData: ChatData{
				RoomID: "room-123",
				Participants: []Participant{
					{ID: 1, Name: "Alice"},
					{ID: 2, Name: "Bob"},
				},
				// We start with a base of 2 rolling events, each with 2 sub-events
				RollingIV: []RollingEvent{
					{
						IvID:   "iv-1",
						IvType: "type-a",
						SubEvents: []SubEvent{
							{Ts: 123456789, Msg: "Hello world, this is the first sub-event."},
							{Ts: 123456790, Msg: "And this is the second one."},
						},
					},
					{
						IvID:   "iv-2",
						IvType: "type-b",
						SubEvents: []SubEvent{
							{Ts: 123456791, Msg: "Here is another sub-event in a different block."},
							{Ts: 123456792, Msg: "Testing 1, 2, 3..."},
						},
					},
				},
			},
			AnalyticsBlob: AnalyticsBlob{
				FeatureA: true,
				FeatureB: false,
				Score:    0.987,
			},
		},
	}
}

// generatePayload creates a JSON payload of approximately targetSize in bytes
func generatePayload(targetSize int) ([]byte, error) {
	json := jsoniter.ConfigFastest
	
	baseEvent := generateBaseEvent()
	
	// Get size of base event
	baseBytes, _ := json.Marshal(baseEvent)
	currentSize := len(baseBytes)
	
	if currentSize > targetSize {
		// Base is already bigger, just return it
		return baseBytes, nil
	}

	// Calculate padding needed
	paddingSize := targetSize - currentSize
	if paddingSize > 0 {
		// To make the JSON more complex and not just one giant string,
		// we'll add more rolling_iv events.
		// A simple padding string is easier to implement for a demo.
		// Let's compromise: we'll add some padding string, but also
		// add a few more rolling events to make the structure deeper.

		baseEvent.Payload.Padding = "..." // Add 3 bytes for quotes and ellipsis
		paddingSize -= 3
		if paddingSize < 0 { paddingSize = 0 }

		// Add some more complex structure
		for i := 0; i < 50 && currentSize < targetSize; i++ {
			newEvent := baseEvent.Payload.ChatData.RollingIV[0]
			newEvent.IvID = fmt.Sprintf("iv-%d", i+3)
			baseEvent.Payload.ChatData.RollingIV = append(baseEvent.Payload.ChatData.RollingIV, newEvent)
			
			// Recalculate size
			b, _ := json.Marshal(baseEvent)
			currentSize = len(b)
			paddingSize = targetSize - currentSize
		}

		// Fill the rest with simple padding
		if paddingSize > 0 {
			padding := make([]byte, paddingSize)
			for i := range padding {
				padding[i] = 'a' // 'a' is 1 byte
			}
			baseEvent.Payload.Padding = string(padding)
		}
	}
	
	return json.Marshal(baseEvent)
}

func main() {
	sizes := map[string]int{
		"100kb": 100 * 1024,
		"1mb":   1 * 1024 * 1024,
		"10mb":  10 * 1024 * 1024,
		"100mb": 100 * 1024 * 1024,
	}

	outDir := flag.String("out", "../testdata", "Output directory for JSON files")
	flag.Parse()

	if err := os.MkdirAll(*outDir, 0755); err != nil {
		log.Fatalf("Failed to create dir: %v", err)
	}

	for name, size := range sizes {
		log.Printf("Generating %s payload...", name)
		data, err := generatePayload(size)
		if err != nil {
			log.Printf("Failed to generate %s: %v", name, err)
			continue
		}

		filename := filepath.Join(*outDir, name+".json")
		if err := os.WriteFile(filename, data, 0644); err != nil {
			log.Printf("Failed to write %s: %v", name, err)
			continue
		}
		log.Printf("✅ Wrote %s (%d bytes)", filename, len(data))
	}
	log.Println("Data generation complete.")
}