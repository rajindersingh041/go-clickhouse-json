// handlers.go
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// APIServer holds the database connection
type APIServer struct {
	db clickhouse.Conn
}

// ingestHandler reads the raw HTTP body and streams it to ClickHouse as a JSON string.
// This is extremely fast as Go does NO parsing.
func (s *APIServer) ingestHandler(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Failed to read body", http.StatusBadRequest)
		return
	}

	// Forward to Python microservice
	resp, err := http.Post(
		"http://localhost:5000/ingest",
		"application/json",
		bytes.NewReader(body),
	)
	if err != nil {
		fmt.Println("Python service error:", err)
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		respBody, _ := io.ReadAll(resp.Body)
		http.Error(w, string(respBody), resp.StatusCode)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	fmt.Fprintln(w, "Data ingested")
}
// fetchSpecificFieldHandler dynamically queries a nested JSON path.
func (s *APIServer) fetchSpecificFieldHandler(w http.ResponseWriter, r *http.Request) {
	// Example: GET /data/query?path=payload.chat_data.room_id
	jsonPath := r.URL.Query().Get("path")
	if jsonPath == "" {
		http.Error(w, "Missing 'path' query parameter", http.StatusBadRequest)
		return
	}

	// ### ⚠️ WARNING: SECURITY RISK ###
	// In a real app, you MUST whitelist 'jsonPath' to prevent SQL injection.
	// This is a simplified example.
	// e.g., if !isValidPath(jsonPath) { http.Error(...) }

	// We build the query dynamically to select ONLY the field we want.
	// This avoids "bloating" the response.
	query := fmt.Sprintf(`SELECT data.%s FROM events ORDER BY inserted_at DESC LIMIT 10`, jsonPath)

	var results []interface{}
	rows, err := s.db.Query(r.Context(), query)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var value interface{}
		if err := rows.Scan(&value); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		results = append(results, value)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results)
}

// fetchSubEventsHandler demonstrates querying your "list of array"
// We use a double ARRAY JOIN to flatten the nested arrays.
func (s *APIServer) fetchSubEventsHandler(w http.ResponseWriter, r *http.Request) {
	// Example: GET /data/sub-events?room=room-123
	roomID := r.URL.Query().Get("room")
	if roomID == "" {
		http.Error(w, "Missing 'room' query parameter", http.StatusBadRequest)
		return
	}

	// This query is the core of your "list of array" request.
	// 1. We filter by room_id
	// 2. We ARRAY JOIN data.payload.chat_data.rolling_iv AS item (explodes the outer array)
	// 3. We ARRAY JOIN item.sub_events AS sub (explodes the *inner* array)
	query := `
    SELECT
        item.iv_id,
        sub.ts,
        sub.msg
    FROM events
    ARRAY JOIN data.payload.chat_data.rolling_iv AS item
    ARRAY JOIN item.sub_events AS sub
    WHERE data.payload.chat_data.room_id = ?
    LIMIT 100;
    `

	// This struct will hold our flat results
	type SubEventResult struct {
		IvID string    `json:"iv_id"`
		Ts   uint64    `json:"ts"`
		Msg  string    `json:"msg"`
	}
	var results []SubEventResult

	rows, err := s.db.Query(r.Context(), query, roomID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	for rows.Next() {
		var res SubEventResult
		if err := rows.Scan(&res.IvID, &res.Ts, &res.Msg); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		results = append(results, res)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(results)
}