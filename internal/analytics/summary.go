package analytics

type Summary struct {
	Result
	P50         float64 `json:"p50"`
	P95         float64 `json:"p95"`
	HistorySize int     `json:"history_size"`
}
