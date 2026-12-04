package analytics

type Result struct {
	Timestamp    int64   `json:"timestamp"`
	Value        float64 `json:"value"`
	RollingAvg   float64 `json:"rolling_avg"`
	StdDev       float64 `json:"std_dev"`
	ZScore       float64 `json:"z_score"`
	IsAnomaly    bool    `json:"is_anomaly"`
	WindowSize   int     `json:"window_size"`
	AnomalyCount int64   `json:"anomaly_count"`
	TotalCount   int64   `json:"total_count"`
}
