package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	cdc "github.com/Trendyol/go-pq-cdc-kafka"
	chproducer "github.com/Trendyol/go-pq-cdc-kafka/clickhouse/producer"
	"github.com/Trendyol/go-pq-cdc-kafka/config"
	cdcconfig "github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/Trendyol/go-pq-cdc/pq/slot"
)

/*
Prerequisites
─────────────
1.  A running PostgreSQL instance with logical replication enabled:

	psql "postgres://cdc_user:cdc_pass@127.0.0.1/cdc_db?replication=database"

	CREATE TABLE orders (
	    id          bigserial PRIMARY KEY,
	    customer_id bigint    NOT NULL,
	    total       numeric   NOT NULL,
	    status      text      NOT NULL DEFAULT 'pending',
	    created_at  timestamptz NOT NULL DEFAULT now()
	);

2.  A running ClickHouse instance with a matching table.
    The MergeTree engine is recommended for CDC workloads because it supports
    high-throughput inserts and easy deduplication via ReplacingMergeTree:

	CREATE TABLE default.orders
	(
	    id          Int64,
	    customer_id Int64,
	    total       Float64,
	    status      String,
	    created_at  DateTime,
	    -- CDC metadata columns (added by the handler below)
	    _cdc_op     String,
	    _cdc_ts     DateTime
	)
	ENGINE = ReplacingMergeTree(_cdc_ts)
	ORDER BY id;

Reuse / extension points
────────────────────────
  • Swap the table names and column mappings inside Handler to match your schema.
  • Use cdc.WithClickHouseResponseHandler(…) to add dead-letter / retry logic.
  • Use cdc.WithClickHousePrometheusMetrics(…) to attach your own collectors.
  • Set cfg.ClickHouse.Compression = "lz4" for network-efficient bulk inserts.
  • Set cfg.ClickHouse.TLSEnable = true when connecting to a cloud instance.
*/

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx := context.Background()

	cfg := config.ClickHouseConnector{
		CDC: cdcconfig.Config{
			Host:      "127.0.0.1",
			Username:  "cdc_user",
			Password:  "cdc_pass",
			Database:  "cdc_db",
			DebugMode: false,
			Publication: publication.Config{
				CreateIfNotExists: true,
				Name:              "cdc_publication",
				Operations: publication.Operations{
					publication.OperationInsert,
					publication.OperationUpdate,
					publication.OperationDelete,
					publication.OperationTruncate,
				},
				Tables: publication.Tables{
					{
						Name:            "orders",
						ReplicaIdentity: publication.ReplicaIdentityFull,
					},
				},
			},
			Slot: slot.Config{
				CreateIfNotExists:           true,
				Name:                        "cdc_ch_slot",
				SlotActivityCheckerInterval: 3000,
			},
			Metric: cdcconfig.MetricConfig{
				Port: 8081,
			},
			Logger: cdcconfig.LoggerConfig{
				LogLevel: slog.LevelInfo,
			},
		},
		ClickHouse: config.ClickHouse{
			// Single-node local ClickHouse; use multiple addresses for a cluster.
			Addr:     []string{"127.0.0.1:9000"},
			Database: "default",
			Username: "default",
			Password: "",

			// Map PostgreSQL table → ClickHouse table.
			// You can route multiple PG tables to the same or different CH tables.
			TableTableMapping: map[string]string{
				"public.orders": "default.orders",
			},

			// Buffer up to 5 000 rows or flush every 500 ms, whichever comes first.
			ProducerBatchSize:           5_000,
			ProducerBatchTickerDuration: 500 * time.Millisecond,

			// Optional tuning
			MaxOpenConns: 4,
			MaxIdleConns: 4,
			DialTimeout:  10 * time.Second,
			Compression:  "lz4",
		},
	}

	connector, err := cdc.NewClickHouseConnector(ctx, cfg, Handler)
	if err != nil {
		slog.Error("new clickhouse connector", "error", err)
		os.Exit(1)
	}

	defer connector.Close()
	connector.Start(ctx)
}

// Handler converts a raw CDC *cdc.Message into one or more ClickHouse row
// messages.  For every INSERT / UPDATE we upsert the current state; for DELETE
// we write a tombstone row with status = "deleted" so the ReplacingMergeTree
// can track deletions.
//
// Column ordering must match the ClickHouse table definition exactly.
func Handler(msg *cdc.Message) []chproducer.Message {
	slog.Info("cdc event", "type", msg.Type, "table", msg.TableName)

	switch {
	case msg.Type.IsInsert() || msg.Type.IsSnapshot() || msg.Type.IsUpdate():
		data := msg.NewData

		return []chproducer.Message{
			{
				// Table is empty here; the connector fills it from TableTableMapping.
				Columns: []string{
					"id", "customer_id", "total", "status",
					"created_at", "_cdc_op", "_cdc_ts",
				},
				Values: []any{
					data["id"],
					data["customer_id"],
					data["total"],
					data["status"],
					data["created_at"],
					string(msg.Type), // "INSERT" | "UPDATE" | "SNAPSHOT"
					msg.EventTime,
				},
			},
		}

	case msg.Type.IsDelete():
		data := msg.OldData

		return []chproducer.Message{
			{
				Columns: []string{
					"id", "customer_id", "total", "status",
					"created_at", "_cdc_op", "_cdc_ts",
				},
				Values: []any{
					data["id"],
					data["customer_id"],
					data["total"],
					"deleted", // mark the row as deleted in ReplacingMergeTree
					data["created_at"],
					"DELETE",
					msg.EventTime,
				},
			},
		}
	}

	return nil
}
