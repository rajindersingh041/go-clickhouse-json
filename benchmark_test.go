// benchmark_test.go
package main

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	jsoniter "github.com/json-iterator/go"
)

var testPayloads = make(map[string][]byte)
var testDBConn clickhouse.Conn

// TestMain sets up the DB connection and loads test data from disk
// This runs ONCE before all benchmarks.
func TestMain(m *testing.M) {
	// 1. Load data from files
	log.Println("Loading test payloads...")
	payloadSizes := []string{"100kb", "1mb", "10mb", "100mb"}
	for _, size := range payloadSizes {
		path := filepath.Join("testdata", size+".json")
		data, err := os.ReadFile(path)
		if err != nil {
			log.Fatalf("Failed to read test file %s. \nDid you run 'go run ./datagen' first?", path)
		}
		testPayloads[size] = data
	}
	log.Printf("Loaded %d test payloads", len(testPayloads))

	// 2. Connect to ClickHouse
	var err error
	testDBConn, err = Connect()
	if err != nil {
		log.Fatalf("Failed to connect to ClickHouse for benchmark: %v", err)
	}

	// 3. Ensure table is clean
	ctx := context.Background()
	_ = testDBConn.Exec(ctx, "TRUNCATE TABLE IF EXISTS events")
	if err := CreateTable(testDBConn); err != nil {
		log.Fatalf("Failed to create table for benchmark: %v", err)
	}

	// 4. Run benchmarks
	code := m.Run()

	// 5. Clean up
	_ = testDBConn.Exec(ctx, "TRUNCATE TABLE IF EXISTS events")
	testDBConn.Close()
	os.Exit(code)
}

// --- Benchmark: Go Operation (Parsing) ---
// This tests how fast Go can parse the JSON.
func BenchmarkGoParse(b *testing.B) {
	type EventData struct {
		// We only define one field to test parsing speed
		// of finding a specific field.
		Payload struct {
			ChatData struct {
				RoomID string `json:"room_id"`
			} `json:"chat_data"`
		} `json:"payload"`
	}

	for size, data := range testPayloads {
		b.Run(size, func(b *testing.B) {
			json := jsoniter.ConfigFastest
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				var event EventData
				if err := json.Unmarshal(data, &event); err != nil {
					b.Fatal(err)
				}
				// We must "use" the result
				if event.Payload.ChatData.RoomID == "" {
					b.Fatal("RoomID not found")
				}
			}
		})
	}
}

// --- Benchmark: ClickHouse Ingestion ---
// This tests how fast we can INSERT the data.
func BenchmarkIngest(b *testing.B) {
	ctx := context.Background()
	for size, data := range testPayloads {
		// Skip 100MB for ingestion benchmark to avoid timeouts,
		// unless you have a very fast machine.
		if size == "100mb" {
			continue
		}
		
		b.Run(size, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				batch, err := testDBConn.PrepareBatch(ctx, "INSERT INTO events")
				if err != nil {
					b.Fatal(err)
				}
				err = batch.Append(
					uuid.New(),
					time.Now(),
					string(data), // Send as string
				)
				if err != nil {
					b.Fatal(err)
				}
				if err := batch.Send(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// --- Benchmark: ClickHouse Query (Specific Field) ---
// This tests how fast ClickHouse can extract one nested field.
func BenchmarkQuerySpecificField(b *testing.B) {
	ctx := context.Background()
	// Ensure there's at least one row of each
	log.Println("Seeding database for query benchmarks...")
	for _, data := range testPayloads {
		batch, _ := testDBConn.PrepareBatch(ctx, "INSERT INTO events")
		_ = batch.Append(uuid.New(), time.Now(), string(data))
		_ = batch.Send()
	}
	log.Println("Seeding complete.")

	query := `SELECT JSONExtractString(data, 'payload', 'chat_data', 'room_id') FROM events LIMIT 1`
	
	b.Run("GetSpecificField", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			var roomID string
			if err := testDBConn.QueryRow(ctx, query).Scan(&roomID); err != nil {
				b.Fatal(err)
			}
			if roomID == "" {
				b.Fatal("RoomID not found")
			}
		}
	})
}

// --- Benchmark: ClickHouse Query (Array Join) ---
// This tests your "list of array" query.
func BenchmarkQueryArrayJoin(b *testing.B) {
	ctx := context.Background()
	
	query := `
    SELECT
        item.iv_id,
        sub.ts,
        sub.msg
    FROM events
    ARRAY JOIN data.payload.chat_data.rolling_iv AS item
    ARRAY JOIN item.sub_events AS sub
    WHERE data.payload.chat_data.room_id = 'room-123'
    LIMIT 10;
    `

	b.Run("DoubleArrayJoin", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rows, err := testDBConn.Query(ctx, query)
			if err != nil {
				b.Fatal(err)
			}
			
			// We must iterate over the results
			var count int
			for rows.Next() {
				var (
					ivID string
					ts   uint64
					msg  string
				)
				if err := rows.Scan(&ivID, &ts, &msg); err != nil {
					rows.Close()
					b.Fatal(err)
				}
				count++
			}
			rows.Close()

			if count == 0 {
				b.Fatal("No results from ARRAY JOIN")
			}
		}
	})
}