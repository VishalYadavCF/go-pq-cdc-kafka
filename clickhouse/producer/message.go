package chproducer

// Message represents a single row destined for ClickHouse.
//
// The user-supplied ClickHouseHandler builds these values from the raw CDC
// *cdc.Message.  Columns and Values must align 1-to-1; every message in a
// single batch that targets the same Table should carry the same column set so
// that ClickHouse's native batch protocol can be used efficiently.
type Message struct {
	// Table is the fully-qualified ClickHouse table name, e.g. "default.events".
	// If empty, the connector falls back to the resolved table name from
	// ClickHouseConnector.cfg.ClickHouse.TableTableMapping.
	Table string

	// Columns is the ordered list of column names for this row.
	Columns []string

	// Values is the ordered list of values that correspond to Columns.
	// Each element must be a type that the ClickHouse driver can marshal
	// (e.g. string, int32, int64, float64, time.Time, []byte, …).
	Values []any
}
