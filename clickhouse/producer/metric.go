package chproducer

import (
	"os"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/prometheus/client_golang/prometheus"
)

const namespace = "go_pq_cdc_clickhouse"

// Metric is the interface that the batch producer uses to record operational
// telemetry.  A Prometheus-backed implementation is provided by NewMetric.
type Metric interface {
	// SetProcessLatency records the end-to-end latency (nanoseconds) from the
	// CDC event time to when the row was handed to the producer.
	SetProcessLatency(latency int64)

	// SetBulkRequestProcessLatency records how long the last PrepareBatch +
	// Send roundtrip took (nanoseconds).
	SetBulkRequestProcessLatency(latency int64)

	// PrometheusCollectors returns the static collectors that should be
	// registered with the pq-cdc Prometheus registry on startup.
	PrometheusCollectors() []prometheus.Collector

	// IncrementSuccessOp bumps the per-table success counter.
	IncrementSuccessOp(tableName string)

	// IncrementErrOp bumps the per-table error counter.
	IncrementErrOp(tableName string)
}

var hostname, _ = os.Hostname()

type metric struct {
	pqCDC                       cdc.Connector
	processLatencyMs            prometheus.Gauge
	bulkRequestProcessLatencyMs prometheus.Gauge
	totalSuccess                map[string]prometheus.Counter
	totalErr                    map[string]prometheus.Counter
	slotName                    string
}

// NewMetric creates a Prometheus-backed Metric.  The pqCDC connector is used
// to register dynamic per-table counters at runtime.
func NewMetric(pqCDC cdc.Connector, slotName string) Metric {
	return &metric{
		pqCDC:    pqCDC,
		slotName: slotName,
		processLatencyMs: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "process_latency",
			Name:      "current",
			Help:      "Latest ClickHouse connector process latency in nanoseconds.",
			ConstLabels: prometheus.Labels{
				"host":      hostname,
				"slot_name": slotName,
			},
		}),
		bulkRequestProcessLatencyMs: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: "bulk_request_process_latency",
			Name:      "current",
			Help:      "Latest ClickHouse connector bulk-request (PrepareBatch+Send) latency in nanoseconds.",
			ConstLabels: prometheus.Labels{
				"host":      hostname,
				"slot_name": slotName,
			},
		}),
		totalSuccess: make(map[string]prometheus.Counter),
		totalErr:     make(map[string]prometheus.Counter),
	}
}

func (m *metric) PrometheusCollectors() []prometheus.Collector {
	return []prometheus.Collector{
		m.processLatencyMs,
		m.bulkRequestProcessLatencyMs,
	}
}

func (m *metric) SetProcessLatency(latency int64) {
	m.processLatencyMs.Set(float64(latency))
}

func (m *metric) SetBulkRequestProcessLatency(latency int64) {
	m.bulkRequestProcessLatencyMs.Set(float64(latency))
}

func (m *metric) IncrementSuccessOp(tableName string) {
	if _, exists := m.totalSuccess[tableName]; !exists {
		m.totalSuccess[tableName] = prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "write",
			Name:      "total",
			Help:      "Total number of rows successfully written to ClickHouse.",
			ConstLabels: prometheus.Labels{
				"slot_name":  m.slotName,
				"table_name": tableName,
				"host":       hostname,
			},
		})
		m.pqCDC.SetMetricCollectors(m.totalSuccess[tableName])
	}

	m.totalSuccess[tableName].Add(1)
}

func (m *metric) IncrementErrOp(tableName string) {
	if _, exists := m.totalErr[tableName]; !exists {
		m.totalErr[tableName] = prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: "err",
			Name:      "total",
			Help:      "Total number of rows that failed to write to ClickHouse.",
			ConstLabels: prometheus.Labels{
				"slot_name":  m.slotName,
				"table_name": tableName,
				"host":       hostname,
			},
		})
		m.pqCDC.SetMetricCollectors(m.totalErr[tableName])
	}

	m.totalErr[tableName].Add(1)
}
