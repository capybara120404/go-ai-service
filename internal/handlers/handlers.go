package handlers

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"go-ai-service/internal/analytics"
	"go-ai-service/internal/metrics"

	"github.com/redis/go-redis/v9"
)

const (
	analyzeCacheKey   = "analyze:latest"
	rawMetricTTL      = 5 * time.Minute
	redisWriteTimeout = 2 * time.Second
	writeBufferSize   = 8192
	maxBodyBytes      = 1 << 20
	requestIDHeader   = "X-Request-ID"
)

type requestIDKey struct{}

type Handler struct {
	rdb          *redis.Client
	engine       *analytics.Engine
	m            *metrics.Metrics
	logger       *slog.Logger
	cacheTTL     time.Duration
	cacheEnabled bool
	writeCh      chan analytics.MetricEvent
	seq          atomic.Uint64
}

func NewHandler(
	rdb *redis.Client,
	engine *analytics.Engine,
	m *metrics.Metrics,
	logger *slog.Logger,
	cacheTTL time.Duration,
	cacheEnabled bool,
) (*Handler, error) {
	if rdb == nil || engine == nil || m == nil || logger == nil {
		return nil, errors.New("handler dependencies must not be nil")
	}
	if cacheTTL <= 0 {
		return nil, fmt.Errorf("cache ttl must be positive, got %s", cacheTTL)
	}
	return &Handler{
		rdb:          rdb,
		engine:       engine,
		m:            m,
		logger:       logger,
		cacheTTL:     cacheTTL,
		cacheEnabled: cacheEnabled,
		writeCh:      make(chan analytics.MetricEvent, writeBufferSize),
	}, nil
}

func WithRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get(requestIDHeader)
		if id == "" {
			id = newRequestID()
		}
		w.Header().Set(requestIDHeader, id)
		ctx := context.WithValue(r.Context(), requestIDKey{}, id)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func requestID(ctx context.Context) string {
	if id, ok := ctx.Value(requestIDKey{}).(string); ok {
		return id
	}
	return "unknown"
}

func newRequestID() string {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 16)
	}
	return hex.EncodeToString(buf)
}

func (h *Handler) RunWriter(ctx context.Context) {
	for {
		select {
		case event := <-h.writeCh:
			h.persistEvent(event)
		case <-ctx.Done():
			return
		}
	}
}

func (h *Handler) persistEvent(event analytics.MetricEvent) {
	key := "metric:" + strconv.FormatInt(event.Timestamp, 10) + ":" + strconv.FormatUint(h.seq.Add(1), 10)
	data, err := json.Marshal(event)
	if err != nil {
		h.logger.Error("event marshal failed", "key", key, "error", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), redisWriteTimeout)
	defer cancel()
	if err := h.rdb.Set(ctx, key, data, rawMetricTTL).Err(); err != nil {
		h.logger.Warn("redis write failed", "key", key, "error", err)
	}
}

func (h *Handler) Ingest(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)

	var event analytics.MetricEvent
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&event); err != nil {
		h.respondError(w, r, "/ingest", http.StatusBadRequest, "invalid json", start)
		return
	}
	if !validEvent(event) {
		h.respondError(w, r, "/ingest", http.StatusBadRequest, "invalid metric values", start)
		return
	}
	if event.Timestamp == 0 {
		event.Timestamp = time.Now().Unix()
	}

	if !h.engine.Process(event) {
		h.m.IncIngestDropped()
		h.logger.Warn("ingest buffer full", "request_id", requestID(r.Context()))
		h.respondError(w, r, "/ingest", http.StatusServiceUnavailable, "ingest buffer full", start)
		return
	}
	select {
	case h.writeCh <- event:
	default:
		h.m.IncIngestDropped()
	}

	h.m.ObserveRequest(r.Method, "/ingest", time.Since(start), http.StatusAccepted)
	h.writeJSON(w, r, http.StatusAccepted, map[string]string{"status": "accepted"})
}

func (h *Handler) Analyze(w http.ResponseWriter, r *http.Request) {
	start := time.Now()

	if h.cacheEnabled {
		cached, err := h.rdb.Get(r.Context(), analyzeCacheKey).Result()
		if err == nil {
			h.m.IncCacheHit()
			h.m.ObserveRequest(r.Method, "/analyze", time.Since(start), http.StatusOK)
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write([]byte(cached)); err != nil {
				h.logger.Warn("response write failed", "request_id", requestID(r.Context()), "error", err)
			}
			return
		}
		h.m.IncCacheMiss()
		if !errors.Is(err, redis.Nil) {
			h.logger.Warn("cache read failed", "request_id", requestID(r.Context()), "error", err)
		}
	}

	data, err := json.Marshal(h.engine.Summary())
	if err != nil {
		h.respondError(w, r, "/analyze", http.StatusInternalServerError, "summary encoding failed", start)
		return
	}
	if h.cacheEnabled {
		if err := h.rdb.Set(r.Context(), analyzeCacheKey, data, h.cacheTTL).Err(); err != nil {
			h.logger.Warn("cache write failed", "request_id", requestID(r.Context()), "error", err)
		}
	}

	h.m.ObserveRequest(r.Method, "/analyze", time.Since(start), http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(data); err != nil {
		h.logger.Warn("response write failed", "request_id", requestID(r.Context()), "error", err)
	}
}

func (h *Handler) Health(w http.ResponseWriter, r *http.Request) {
	h.writeJSON(w, r, http.StatusOK, map[string]string{"status": "ok"})
}

func validEvent(event analytics.MetricEvent) bool {
	if event.Timestamp < 0 {
		return false
	}
	if math.IsNaN(event.CPU) || math.IsInf(event.CPU, 0) || event.CPU < 0 {
		return false
	}
	if math.IsNaN(event.RPS) || math.IsInf(event.RPS, 0) || event.RPS < 0 {
		return false
	}
	return true
}

func (h *Handler) respondError(w http.ResponseWriter, r *http.Request, endpoint string, status int, message string, start time.Time) {
	h.m.ObserveRequest(r.Method, endpoint, time.Since(start), status)
	h.writeJSON(w, r, status, map[string]string{"error": message})
}

func (h *Handler) writeJSON(w http.ResponseWriter, r *http.Request, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		h.logger.Warn("response encode failed", "request_id", requestID(r.Context()), "error", err)
	}
}
