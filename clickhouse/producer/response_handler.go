package chproducer

import (
	"fmt"

	"github.com/Trendyol/go-pq-cdc/logger"
)

// ResponseHandlerContext carries the outcome of a single ClickHouse batch row
// operation back to the caller.
type ResponseHandlerContext struct {
	// Message is the row that was attempted.
	Message *Message
	// Err is non-nil when the write failed.
	Err error
}

// ResponseHandler receives callbacks for every row-level outcome produced by
// the batch producer.  Implement this interface to add custom retry logic,
// dead-letter routing, or alerting.
type ResponseHandler interface {
	OnSuccess(ctx *ResponseHandlerContext)
	OnError(ctx *ResponseHandlerContext)
}

// DefaultResponseHandler logs transient errors and panics on permanent ones,
// matching the behaviour of the Kafka sink's DefaultResponseHandler.
type DefaultResponseHandler struct{}

func (d *DefaultResponseHandler) OnSuccess(_ *ResponseHandlerContext) {}

func (d *DefaultResponseHandler) OnError(ctx *ResponseHandlerContext) {
	if ctx.Err == nil {
		return
	}

	logger.Error("clickhouse batch flush error",
		"error", ctx.Err,
		"table", ctx.Message.Table,
	)

	// Treat all ClickHouse write errors as permanent to prevent replication
	// slot advancement past an undelivered event.
	panic(fmt.Errorf("permanent clickhouse error on table %s: %w", ctx.Message.Table, ctx.Err))
}
