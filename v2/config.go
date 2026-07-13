package binlog

type Config struct {
	Addr     string
	User     string
	Password string

	ColumnTag string

	// IncludeTableRegex limits subscribed binlog tables, e.g. ^crm_db\\..*$
	IncludeTableRegex []string
	// ExcludeTableRegex excludes tables after include matching.
	ExcludeTableRegex []string
	ServerId          uint32

	PosHandler PositionHandler
}
