package config

import (
	"math"
	"strconv"
	"time"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/segmentio/kafka-go"
)

// ClickHouse holds all configuration for the ClickHouse sink.
type ClickHouse struct {
	// Addr is the list of ClickHouse server addresses (host:port).
	Addr []string `yaml:"addr"`
	// Database is the ClickHouse database name.
	Database string `yaml:"database"`
	// Username is the ClickHouse user.
	Username string `yaml:"username"`
	// Password is the ClickHouse password.
	Password string `yaml:"password"`

	// TableTableMapping maps a fully-qualified PostgreSQL table (schema.table) to
	// the destination ClickHouse table name.  When empty, every replicated table is
	// forwarded and the handler receives the raw PostgreSQL name.
	TableTableMapping map[string]string `yaml:"tableTableMapping"`

	// ProducerBatchSize is the maximum number of rows buffered before a forced flush.
	// Defaults to 10 000.
	ProducerBatchSize int `yaml:"producerBatchSize"`
	// ProducerBatchTickerDuration is the maximum time between two flushes.
	// Defaults to 10 s.
	ProducerBatchTickerDuration time.Duration `yaml:"producerBatchTickerDuration"`

	// MaxOpenConns / MaxIdleConns tune the connection pool.
	MaxOpenConns int `yaml:"maxOpenConns"`
	MaxIdleConns int `yaml:"maxIdleConns"`

	// DialTimeout is the timeout for establishing a new ClickHouse connection.
	// Defaults to 10 s.
	DialTimeout time.Duration `yaml:"dialTimeout"`

	// Compression selects the wire-level compression: "lz4", "zstd", or "" (none).
	Compression string `yaml:"compression"`
	// TLSEnable wraps the connection in TLS.
	TLSEnable bool `yaml:"tlsEnable"`
	// Debug enables verbose driver-level logging.
	Debug bool `yaml:"debug"`
}

// ClickHouseConnector is the top-level configuration object passed to NewClickHouseConnector.
type ClickHouseConnector struct {
	CDC        config.Config
	ClickHouse ClickHouse `yaml:"clickhouse" mapstructure:"clickhouse"`
}

// SetDefault fills in zero-value ClickHouse config fields with sensible defaults.
func (c *ClickHouseConnector) SetDefault() {
	if c.ClickHouse.ProducerBatchSize == 0 {
		c.ClickHouse.ProducerBatchSize = 10_000
	}

	if c.ClickHouse.ProducerBatchTickerDuration == 0 {
		c.ClickHouse.ProducerBatchTickerDuration = 10 * time.Second
	}

	if c.ClickHouse.MaxOpenConns == 0 {
		c.ClickHouse.MaxOpenConns = 5
	}

	if c.ClickHouse.MaxIdleConns == 0 {
		c.ClickHouse.MaxIdleConns = 5
	}

	if c.ClickHouse.DialTimeout == 0 {
		c.ClickHouse.DialTimeout = 10 * time.Second
	}
}

type Kafka struct {
	ProducerBatchBytes          string            `yaml:"producerBatchBytes"`
	TableTopicMapping           map[string]string `yaml:"tableTopicMapping"`
	InterCA                     []byte            `yaml:"interCA"`
	ScramUsername               string            `yaml:"scramUsername"`
	ScramPassword               string            `yaml:"scramPassword"`
	RootCA                      []byte            `yaml:"rootCA"`
	ClientID                    string            `yaml:"clientID"`
	Balancer                    string            `yaml:"balancer"`
	Brokers                     []string          `yaml:"brokers"`
	MetadataTopics              []string          `yaml:"metadataTopics"`
	ProducerMaxAttempts         int               `yaml:"producerMaxAttempts"`
	ReadTimeout                 time.Duration     `yaml:"readTimeout"`
	WriteTimeout                time.Duration     `yaml:"writeTimeout"`
	RequiredAcks                int               `yaml:"requiredAcks"`
	ProducerBatchSize           int               `yaml:"producerBatchSize"`
	MetadataTTL                 time.Duration     `yaml:"metadataTTL"`
	ProducerBatchTickerDuration time.Duration     `yaml:"producerBatchTickerDuration"`
	Compression                 int8              `yaml:"compression"`
	SecureConnection            bool              `yaml:"secureConnection"`
	AllowAutoTopicCreation      bool              `yaml:"allowAutoTopicCreation"`
}

type Connector struct {
	CDC   config.Config
	Kafka Kafka `yaml:"kafka" mapstructure:"kafka"`
}

func (k *Kafka) GetBalancer() kafka.Balancer {
	switch k.Balancer {
	case "", "Hash":
		return &kafka.Hash{}
	case "LeastBytes":
		return &kafka.LeastBytes{}
	case "RoundRobin":
		return &kafka.RoundRobin{}
	case "ReferenceHash":
		return &kafka.ReferenceHash{}
	case "CRC32Balancer":
		return kafka.CRC32Balancer{}
	case "Murmur2Balancer":
		return kafka.Murmur2Balancer{}
	default:
		panic("invalid kafka balancer method, given: " + k.Balancer)
	}
}

func (k *Kafka) GetCompression() int8 {
	if k.Compression < 0 || k.Compression > 4 {
		panic("invalid kafka compression method, given: " + strconv.Itoa(int(k.Compression)))
	}
	return k.Compression
}

func (c *Connector) SetDefault() {
	if c.Kafka.ReadTimeout == 0 {
		c.Kafka.ReadTimeout = 30 * time.Second
	}

	if c.Kafka.WriteTimeout == 0 {
		c.Kafka.WriteTimeout = 30 * time.Second
	}

	if c.Kafka.ProducerBatchTickerDuration == 0 {
		c.Kafka.ProducerBatchTickerDuration = 10 * time.Second
	}

	if c.Kafka.ProducerBatchSize == 0 {
		c.Kafka.ProducerBatchSize = 2000
	}

	if c.Kafka.ProducerBatchBytes == "" {
		c.Kafka.ProducerBatchBytes = "1mb"
	}

	if c.Kafka.RequiredAcks == 0 {
		c.Kafka.RequiredAcks = 1
	}

	if c.Kafka.MetadataTTL == 0 {
		c.Kafka.MetadataTTL = 60 * time.Second
	}

	if c.Kafka.ProducerMaxAttempts == 0 {
		c.Kafka.ProducerMaxAttempts = math.MaxInt
	}
}
