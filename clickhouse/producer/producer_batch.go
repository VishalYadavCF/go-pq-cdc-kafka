package chproducer

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
)

// batch buffers CDC rows in memory and flushes them to ClickHouse in bulk
// using the native binary protocol (PrepareBatch / Send).
//
// Flush is triggered by whichever condition fires first:
//   - Row count reaches batchLimit.
//   - The batchTicker fires (wall-clock interval).
//
// A successful flush advances the PostgreSQL replication-slot ACK so the slot
// does not grow unboundedly.  A failed flush skips the ACK, preserving
// at-least-once delivery semantics.
type batch struct {
	responseHandler     ResponseHandler
	metric              Metric
	batchTicker         *time.Ticker
	conn                driver.Conn
	lastAckCtx          *replication.ListenerContext
	messages            []Message
	batchTickerDuration time.Duration
	batchLimit          int
	currentMessageBytes int64
	flushLock           sync.Mutex
	hasPendingMsg       bool
}

func newBatch(
	batchTime time.Duration,
	conn driver.Conn,
	batchLimit int,
	responseHandler ResponseHandler,
	slotName string,
	pqCDC cdc.Connector,
) *batch {
	return &batch{
		batchTickerDuration: batchTime,
		batchTicker:         time.NewTicker(batchTime),
		metric:              NewMetric(pqCDC, slotName),
		messages:            make([]Message, 0, batchLimit),
		conn:                conn,
		batchLimit:          batchLimit,
		responseHandler:     responseHandler,
	}
}

// startBatchTicker launches the background goroutine that periodically flushes
// the buffer.  Must be called once before any Produce calls.
func (b *batch) startBatchTicker() {
	go func() {
		for {
			<-b.batchTicker.C
			b.flushMessages()
		}
	}()
}

// close stops the ticker and performs a final flush.
func (b *batch) close() {
	b.batchTicker.Stop()
	b.flushMessages()
}

// hasPendingMessages reports whether there are rows that have not yet been
// acknowledged to PostgreSQL.
func (b *batch) hasPendingMessages() bool {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	return len(b.messages) > 0 || b.hasPendingMsg
}

// addEvents appends messages to the buffer.  When the buffer reaches
// batchLimit it triggers an immediate flush.
func (b *batch) addEvents(
	ctx *replication.ListenerContext,
	messages []Message,
	eventTime time.Time,
	isLastChunk bool,
) {
	b.flushLock.Lock()

	b.messages = append(b.messages, messages...)
	for i := range messages {
		b.currentMessageBytes += estimateMessageSize(messages[i])
	}
	b.hasPendingMsg = true

	if isLastChunk {
		b.lastAckCtx = ctx
	}

	shouldFlush := len(b.messages) >= b.batchLimit
	b.flushLock.Unlock()

	if isLastChunk {
		b.metric.SetProcessLatency(time.Since(eventTime).Nanoseconds())
	}

	if shouldFlush {
		b.flushMessages()
	}
}

// flushMessages drains the buffer.  Messages are grouped by target table; for
// each group a single native ClickHouse batch is prepared and sent.
//
// If every table group succeeds, the replication-slot ACK is advanced.
// If any table group fails, the ACK is withheld so the connector can restart
// from the last confirmed position.
func (b *batch) flushMessages() {
	b.flushLock.Lock()
	defer b.flushLock.Unlock()

	if len(b.messages) == 0 {
		return
	}

	startedTime := time.Now()

	// Group messages by table while preserving insertion order of tables.
	tableGroups := make(map[string][]Message, 8)
	tableOrder := make([]string, 0, 8)

	for i := range b.messages {
		t := b.messages[i].Table
		if _, seen := tableGroups[t]; !seen {
			tableOrder = append(tableOrder, t)
		}
		tableGroups[t] = append(tableGroups[t], b.messages[i])
	}

	ctx := context.Background()
	allSucceeded := true

	for _, table := range tableOrder {
		msgs := tableGroups[table]
		if len(msgs) == 0 || len(msgs[0].Columns) == 0 {
			continue
		}

		if err := b.insertTable(ctx, table, msgs); err != nil {
			allSucceeded = false
		}
	}

	b.metric.SetBulkRequestProcessLatency(time.Since(startedTime).Nanoseconds())

	// Reset buffer regardless of outcome so we do not re-send on next tick.
	b.messages = b.messages[:0]
	b.currentMessageBytes = 0

	if allSucceeded {
		b.hasPendingMsg = false
		if b.lastAckCtx != nil {
			if err := b.lastAckCtx.Ack(); err != nil {
				logger.Error("clickhouse ack", "error", err)
			}

			b.lastAckCtx = nil
		}
	} else {
		logger.Warn("clickhouse flush had errors – skipping ACK to preserve message ordering")
	}

	b.batchTicker.Reset(b.batchTickerDuration)
}

// insertTable sends all rows for a single ClickHouse table using a native
// PrepareBatch call.  It returns an error when preparation, any append, or
// the final Send fails; the ResponseHandler is called for every affected row.
func (b *batch) insertTable(ctx context.Context, table string, msgs []Message) error {
	cols := msgs[0].Columns
	query := fmt.Sprintf("INSERT INTO %s (%s)", table, strings.Join(cols, ", "))

	chBatch, err := b.conn.PrepareBatch(ctx, query)
	if err != nil {
		b.metric.IncrementErrOp(table)
		b.responseHandler.OnError(&ResponseHandlerContext{
			Message: &msgs[0],
			Err:     fmt.Errorf("PrepareBatch %q: %w", table, err),
		})

		return err
	}

	for i := range msgs {
		if err := chBatch.Append(msgs[i].Values...); err != nil {
			b.metric.IncrementErrOp(table)
			b.responseHandler.OnError(&ResponseHandlerContext{
				Message: &msgs[i],
				Err:     fmt.Errorf("Append row to %q: %w", table, err),
			})

			_ = chBatch.Abort()

			return err
		}
	}

	if err := chBatch.Send(); err != nil {
		b.metric.IncrementErrOp(table)
		b.responseHandler.OnError(&ResponseHandlerContext{
			Message: &msgs[0],
			Err:     fmt.Errorf("Send batch to %q: %w", table, err),
		})

		return err
	}

	// All rows committed successfully – fire OnSuccess for each.
	for i := range msgs {
		b.metric.IncrementSuccessOp(table)
		b.responseHandler.OnSuccess(&ResponseHandlerContext{Message: &msgs[i]})
	}

	return nil
}

// estimateMessageSize returns a rough byte estimate for a single Message so
// the connector can log approximate throughput; it does not affect flush logic.
func estimateMessageSize(msg Message) int64 {
	size := int64(len(msg.Table))

	for _, col := range msg.Columns {
		size += int64(len(col))
	}

	for _, val := range msg.Values {
		switch v := val.(type) {
		case string:
			size += int64(len(v))
		case []byte:
			size += int64(len(v))
		default:
			size += 8 // conservative fixed-width estimate
		}
	}

	return size
}
