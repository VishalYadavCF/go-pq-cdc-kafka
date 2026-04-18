package chproducer

import (
	"time"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc-kafka/config"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
)

// Producer wraps the internal batch and exposes the operations used by the
// ClickHouseConnector.
type Producer struct {
	ProducerBatch *batch
}

// NewProducer constructs a Producer.  The caller must call StartBatch before
// the first Produce call.
func NewProducer(
	conn driver.Conn,
	cfg *config.ClickHouseConnector,
	responseHandler ResponseHandler,
	pqCDC cdc.Connector,
) (Producer, error) {
	return Producer{
		ProducerBatch: newBatch(
			cfg.ClickHouse.ProducerBatchTickerDuration,
			conn,
			cfg.ClickHouse.ProducerBatchSize,
			responseHandler,
			cfg.CDC.Slot.Name,
			pqCDC,
		),
	}, nil
}

// StartBatch launches the background flush ticker.
func (p *Producer) StartBatch() {
	p.ProducerBatch.startBatchTicker()
}

// Produce adds messages to the buffer.  isLastChunk indicates that ctx holds
// the ACK context for the current replication message; only the final chunk
// should carry isLastChunk = true when a single CDC event is split across
// multiple batches.
func (p *Producer) Produce(
	ctx *replication.ListenerContext,
	eventTime time.Time,
	messages []Message,
	isLastChunk bool,
) {
	p.ProducerBatch.addEvents(ctx, messages, eventTime, isLastChunk)
}

// Close flushes the remaining buffer and closes the ClickHouse connection.
func (p *Producer) Close() error {
	p.ProducerBatch.close()
	return p.ProducerBatch.conn.Close()
}

// GetMetric returns the Prometheus-backed metric collector.
func (p *Producer) GetMetric() Metric {
	return p.ProducerBatch.metric
}

// HasPendingMessages reports whether there are unflushed / unacknowledged rows.
func (p *Producer) HasPendingMessages() bool {
	return p.ProducerBatch.hasPendingMessages()
}
