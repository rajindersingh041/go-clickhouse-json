// main.go
package main

import (
	"log"
	"net/http"
)

func main() {
	// 1. Connect to ClickHouse
	conn, err := Connect()
	if err != nil {
		log.Fatalf("❌ Could not connect to ClickHouse: %v", err)
	}
	defer conn.Close()

	// 2. Ensure table exists
	if err := CreateTable(conn); err != nil {
		log.Fatalf("❌ Could not create table: %v", err)
	}

	// 3. Create our API server struct (holds the DB connection)
	api := &APIServer{
		db: conn,
	}

	// 4. Set up the ServeMux and endpoints
	mux := http.NewServeMux()
	mux.HandleFunc("POST /ingest", api.ingestHandler)
	mux.HandleFunc("GET /data/query", api.fetchSpecificFieldHandler)
	mux.HandleFunc("GET /data/sub-events", api.fetchSubEventsHandler)

	// 5. Start the server
	log.Println("🚀 HTTP server starting on :8080")
	if err := http.ListenAndServe(":8080", mux); err != nil {
		log.Fatalf("❌ Server failed: %v", err)
	}
}