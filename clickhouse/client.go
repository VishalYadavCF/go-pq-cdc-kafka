package clickhouse

import (
	"context"
	"crypto/tls"
	"time"

	goch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/Trendyol/go-pq-cdc-kafka/config"
	"github.com/pkg/errors"
)

// Client abstracts a live ClickHouse connection.
type Client interface {
	// Connection returns the underlying driver connection for use by the producer.
	Connection() driver.Conn
}

type client struct {
	conn driver.Conn
}

func (c *client) Connection() driver.Conn { return c.conn }

// NewClient opens a connection to ClickHouse using the options in cfg and
// performs an initial Ping to verify connectivity.  Returns an error when the
// server is unreachable or authentication fails.
func NewClient(cfg *config.ClickHouseConnector) (Client, error) {
	opts := &goch.Options{
		Addr: cfg.ClickHouse.Addr,
		Auth: goch.Auth{
			Database: cfg.ClickHouse.Database,
			Username: cfg.ClickHouse.Username,
			Password: cfg.ClickHouse.Password,
		},
		DialTimeout:     cfg.ClickHouse.DialTimeout,
		MaxOpenConns:    cfg.ClickHouse.MaxOpenConns,
		MaxIdleConns:    cfg.ClickHouse.MaxIdleConns,
		ConnMaxLifetime: time.Hour,
	}

	if cfg.ClickHouse.Debug {
		opts.Debugf = func(format string, v ...interface{}) {}
	}

	if cfg.ClickHouse.TLSEnable {
		opts.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	switch cfg.ClickHouse.Compression {
	case "lz4":
		opts.Compression = &goch.Compression{Method: goch.CompressionLZ4}
	case "zstd":
		opts.Compression = &goch.Compression{Method: goch.CompressionZSTD}
	}

	conn, err := goch.Open(opts)
	if err != nil {
		return nil, errors.Wrap(err, "clickhouse open connection")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if err := conn.Ping(ctx); err != nil {
		return nil, errors.Wrap(err, "clickhouse ping")
	}

	return &client{conn: conn}, nil
}
