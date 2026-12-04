package metrics

import (
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	httpRequests   *prometheus.CounterVec
	httpDuration   *prometheus.HistogramVec
	cacheHits      prometheus.Counter
	cacheMisses    prometheus.Counter
	anomaliesTotal prometheus.Counter
	anomalyRate    prometheus.Gauge
	ingestDropped  prometheus.Counter
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		httpRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total",
			Help: "Total HTTP requests by method, endpoint and status code.",
		}, []string{"method", "endpoint", "status"}),
		httpDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "http_request_duration_seconds",
			Help:    "HTTP request duration in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "endpoint"}),
		cacheHits: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cache_hits_total",
			Help: "Redis cache hits on /analyze.",
		}),
		cacheMisses: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cache_misses_total",
			Help: "Redis cache misses on /analyze.",
		}),
		anomaliesTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "anomalies_total",
			Help: "Total detected anomalies.",
		}),
		anomalyRate: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "anomaly_rate",
			Help: "Anomaly fraction over the last refresh interval.",
		}),
		ingestDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "ingest_dropped_total",
			Help: "Events dropped due to full buffers.",
		}),
	}
	reg.MustRegister(
		m.httpRequests, m.httpDuration, m.cacheHits, m.cacheMisses,
		m.anomaliesTotal, m.anomalyRate, m.ingestDropped,
	)
	return m
}

func (m *Metrics) ObserveRequest(method, endpoint string, duration time.Duration, status int) {
	m.httpRequests.WithLabelValues(method, endpoint, strconv.Itoa(status)).Inc()
	m.httpDuration.WithLabelValues(method, endpoint).Observe(duration.Seconds())
}

func (m *Metrics) IncCacheHit() {
	m.cacheHits.Inc()
}

func (m *Metrics) IncCacheMiss() {
	m.cacheMisses.Inc()
}

func (m *Metrics) IncIngestDropped() {
	m.ingestDropped.Inc()
}

func (m *Metrics) AddAnomalies(count float64) {
	if count > 0 {
		m.anomaliesTotal.Add(count)
	}
}

func (m *Metrics) SetAnomalyRate(rate float64) {
	m.anomalyRate.Set(rate)
}
