package cdc

import (
	"context"
	"fmt"
	"strings"
	"sync"

	gocdc "github.com/Trendyol/go-pq-cdc"
	"github.com/Trendyol/go-pq-cdc-kafka/clickhouse"
	chproducer "github.com/Trendyol/go-pq-cdc-kafka/clickhouse/producer"
	"github.com/Trendyol/go-pq-cdc-kafka/config"
	"github.com/Trendyol/go-pq-cdc-kafka/internal/slices"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	"github.com/Trendyol/go-pq-cdc/pq/timescaledb"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
)

// ClickHouseHandler is the user-supplied transformation function that converts
// a raw CDC event into one or more ClickHouse row messages.
//
// Return an empty slice to silently skip the event (the replication ACK is
// still advanced when there are no pending rows).
type ClickHouseHandler func(event *Message) []chproducer.Message

// ClickHouseConnector is the public interface for the ClickHouse sink.
// It mirrors the Connector interface so the two sinks are interchangeable.
type ClickHouseConnector interface {
	Start(ctx context.Context)
	WaitUntilReady(ctx context.Context) error
	Close()
}

// ClickHouseOption is a functional option for NewClickHouseConnector.
type ClickHouseOption func(ClickHouseConnector)

// ClickHouseOptions applies a list of options to a connector.
type ClickHouseOptions []ClickHouseOption

func (ops ClickHouseOptions) apply(c ClickHouseConnector) {
	for _, op := range ops {
		op(c)
	}
}

// WithClickHouseResponseHandler overrides the default response handler that is
// called after every batch flush.
func WithClickHouseResponseHandler(h chproducer.ResponseHandler) ClickHouseOption {
	return func(c ClickHouseConnector) {
		c.(*clickhouseConnector).responseHandler = h
	}
}

// WithClickHousePrometheusMetrics registers additional Prometheus collectors
// alongside the built-in ones.
func WithClickHousePrometheusMetrics(collectors []prometheus.Collector) ClickHouseOption {
	return func(c ClickHouseConnector) {
		c.(*clickhouseConnector).metrics = collectors
	}
}

// WithClickHouseLogger overrides the structured logger used by the CDC library.
func WithClickHouseLogger(l logger.Logger) ClickHouseOption {
	return func(c ClickHouseConnector) {
		c.(*clickhouseConnector).cfg.CDC.Logger.Logger = l
	}
}

// clickhouseConnector is the private implementation.
type clickhouseConnector struct {
	partitionCache  sync.Map
	cdc             gocdc.Connector
	client          clickhouse.Client
	producer        chproducer.Producer
	handler         ClickHouseHandler
	responseHandler chproducer.ResponseHandler
	cfg             *config.ClickHouseConnector
	readyCh         chan struct{}
	metrics         []prometheus.Collector
}

// NewClickHouseConnector builds a fully initialised ClickHouseConnector.
// It connects to both PostgreSQL (via go-pq-cdc) and ClickHouse, wiring them
// together through the supplied handler.
func NewClickHouseConnector(
	ctx context.Context,
	cfg config.ClickHouseConnector,
	handler ClickHouseHandler,
	options ...ClickHouseOption,
) (ClickHouseConnector, error) {
	cfg.SetDefault()

	conn := &clickhouseConnector{
		cfg:     &cfg,
		handler: handler,
		readyCh: make(chan struct{}, 1),
	}

	ClickHouseOptions(options).apply(conn)

	// Initialise the PostgreSQL CDC connector.
	pqCDC, err := gocdc.NewConnector(ctx, conn.cfg.CDC, conn.chListener)
	if err != nil {
		return nil, errors.Wrap(err, "pq-cdc new connector")
	}
	conn.cdc = pqCDC
	conn.cfg.CDC = *pqCDC.GetConfig()

	// Open the ClickHouse connection.
	chClient, err := clickhouse.NewClient(conn.cfg)
	if err != nil {
		return nil, errors.Wrap(err, "clickhouse new client")
	}
	conn.client = chClient

	if conn.responseHandler == nil {
		conn.responseHandler = &chproducer.DefaultResponseHandler{}
	}

	// Build the producer from the live connection.
	conn.producer, err = chproducer.NewProducer(
		chClient.Connection(),
		conn.cfg,
		conn.responseHandler,
		pqCDC,
	)
	if err != nil {
		return nil, errors.Wrap(err, "clickhouse new producer")
	}

	// Register Prometheus metrics with the pq-cdc registry.
	pqCDC.SetMetricCollectors(conn.producer.GetMetric().PrometheusCollectors()...)
	pqCDC.SetMetricCollectors(conn.metrics...)

	return conn, nil
}

// Start begins processing.  In normal CDC mode it is non-blocking: the
// replication stream runs in a goroutine.  In snapshot-only mode it blocks
// until the snapshot is complete.
func (c *clickhouseConnector) Start(ctx context.Context) {
	if c.cfg.CDC.IsSnapshotOnlyMode() {
		logger.Info("clickhouse connector: starting snapshot-only mode")
		c.producer.StartBatch()
		c.readyCh <- struct{}{}
		c.cdc.Start(ctx)
		logger.Info("clickhouse connector: snapshot-only mode completed")

		return
	}

	go func() {
		logger.Info("clickhouse connector: waiting for CDC to become ready…")
		if err := c.cdc.WaitUntilReady(ctx); err != nil {
			panic(err)
		}
		logger.Info("clickhouse connector: batch producer started")
		c.producer.StartBatch()
		c.readyCh <- struct{}{}
	}()

	c.cdc.Start(ctx)
}

// WaitUntilReady blocks until the connector has successfully started or the
// context is cancelled.
func (c *clickhouseConnector) WaitUntilReady(ctx context.Context) error {
	select {
	case <-c.readyCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close flushes any pending rows, closes the ClickHouse connection and tears
// down the CDC replication stream.
func (c *clickhouseConnector) Close() {
	if !chIsClosed(c.readyCh) {
		close(c.readyCh)
	}

	c.cdc.Close()

	if err := c.producer.Close(); err != nil {
		logger.Error("clickhouse producer close", "error", err)
	}
}

// chListener is the callback invoked by go-pq-cdc for every replication event.
func (c *clickhouseConnector) chListener(ctx *replication.ListenerContext) {
	var msg *Message

	switch m := ctx.Message.(type) {
	case *format.Insert:
		msg = NewInsertMessage(m)
	case *format.Update:
		msg = NewUpdateMessage(m)
	case *format.Delete:
		msg = NewDeleteMessage(m)
	case *format.Snapshot:
		msg = NewSnapshotMessage(m)
	default:
		return
	}

	fullTableName := chFullTableName(msg.TableNamespace, msg.TableName)

	chTable, ok := c.resolveTableMapping(fullTableName, msg.TableNamespace, msg.TableName)
	if !ok {
		if c.producer.HasPendingMessages() {
			logger.Warn("clickhouse: skipping ACK – pending messages in batch", "table", fullTableName)
			return
		}
		if err := ctx.Ack(); err != nil {
			logger.Error("clickhouse ack", "error", err)
		}

		return
	}

	events := c.handler(msg)
	if len(events) == 0 {
		if c.producer.HasPendingMessages() {
			logger.Warn("clickhouse: skipping ACK – pending messages in batch", "table", fullTableName)
			return
		}
		if err := ctx.Ack(); err != nil {
			logger.Error("clickhouse ack", "error", err)
		}

		return
	}

	// Apply the resolved ClickHouse table name to every event that did not
	// supply its own (handler can override per-row by setting Message.Table).
	for i := range events {
		if events[i].Table == "" {
			events[i].Table = chTable
		}
	}

	batchSizeLimit := c.cfg.ClickHouse.ProducerBatchSize
	if len(events) > batchSizeLimit {
		chunks := slices.ChunkWithSize(events, batchSizeLimit)
		lastIdx := len(chunks) - 1
		for idx, chunk := range chunks {
			c.producer.Produce(ctx, msg.EventTime, chunk, idx == lastIdx)
		}
	} else {
		c.producer.Produce(ctx, msg.EventTime, events, true)
	}
}

// resolveTableMapping returns the destination ClickHouse table name for the
// given PostgreSQL table.
//
//   - When TableTableMapping is empty, every table is allowed and the
//     fully-qualified PostgreSQL name (schema.table) is returned as-is.
//   - When the mapping is populated, only tables present in the map are
//     forwarded; unmapped tables return ("", false).
//   - TimescaleDB hypertable partitions and generic _NNN suffix partitions are
//     transparently resolved to their parent table.
func (c *clickhouseConnector) resolveTableMapping(
	fullTableName, tableNamespace, tableName string,
) (string, bool) {
	mapping := c.cfg.ClickHouse.TableTableMapping

	// Empty mapping → pass all tables through, keep the PG name.
	if len(mapping) == 0 {
		return fullTableName, true
	}

	if chTable, exists := mapping[fullTableName]; exists {
		return chTable, true
	}

	// TimescaleDB hypertable partition.
	if t, ok := timescaledb.HyperTables.Load(fullTableName); ok {
		parentName := t.(string)
		if chTable, exists := mapping[parentName]; exists {
			return chTable, true
		}
	}

	// Generic partitioned-table: try progressively shorter prefixes.
	if parentName := c.chGetParentTableName(fullTableName, tableNamespace, tableName); parentName != "" {
		if chTable, exists := mapping[parentName]; exists {
			return chTable, true
		}
	}

	return "", false
}

func (c *clickhouseConnector) chGetParentTableName(fullTableName, tableNamespace, tableName string) string {
	if cached, found := c.partitionCache.Load(fullTableName); found {
		parentName, ok := cached.(string)
		if !ok {
			logger.Error("clickhouse: invalid cache value type for table", "table", fullTableName)
			return ""
		}

		if parentName != "" {
			logger.Debug("clickhouse: matched partition to parent (cache)",
				"partition", fullTableName, "parent", parentName)
		}

		return parentName
	}

	parentName := c.chFindParentTable(tableNamespace, tableName)
	c.partitionCache.Store(fullTableName, parentName)

	if parentName != "" {
		logger.Debug("clickhouse: matched partition to parent",
			"partition", fullTableName, "parent", parentName)
	}

	return parentName
}

func (c *clickhouseConnector) chFindParentTable(tableNamespace, tableName string) string {
	parts := strings.Split(tableName, "_")
	if len(parts) <= 1 {
		return ""
	}

	for i := 1; i < len(parts); i++ {
		candidate := strings.Join(parts[:i], "_")
		fullCandidate := chFullTableName(tableNamespace, candidate)
		if _, exists := c.cfg.ClickHouse.TableTableMapping[fullCandidate]; exists {
			return fullCandidate
		}
	}

	return ""
}

func chFullTableName(ns, table string) string {
	return fmt.Sprintf("%s.%s", ns, table)
}

func chIsClosed[T any](ch <-chan T) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
