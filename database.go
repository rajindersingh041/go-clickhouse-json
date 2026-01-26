// database.go
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
)

func Connect() (clickhouse.Conn, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{"localhost:9000"},
		Auth: clickhouse.Auth{
			Database: "mydatabase",
			Username: "myuser",
			Password: "mypassword",
		},
		ClientInfo: clickhouse.ClientInfo{
			Products: []struct {
				Name    string
				Version string
			}{
				{Name: "go-json-benchmark", Version: "1.0"},
			},
		},
		Settings: clickhouse.Settings{
			"max_execution_time": 60,
			"allow_experimental_json_type": 1,
		},
		DialTimeout: 5 * time.Second,
	})

	if err != nil {
		return nil, err
	}

	if err := conn.Ping(context.Background()); err != nil {
		return nil, err
	}

	log.Println("✅ Connected to ClickHouse")
	return conn, nil
}

func CreateTable(conn clickhouse.Conn) error {
	ctx := context.Background()
	// We use String type to store JSON and parse it using ClickHouse JSON functions
	// This is more reliable and still performs well for JSON queries
	query := `
    CREATE TABLE IF NOT EXISTS events (
        event_id UUID,
        inserted_at DateTime,
        data JSON
    ) ENGINE = MergeTree()
    ORDER BY inserted_at;
    `
	err := conn.Exec(ctx, query)
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}
	log.Println("✅ Table 'events' is ready")
	return nil
}