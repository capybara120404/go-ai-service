package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"go-ai-service/internal/analytics"
	"go-ai-service/internal/handlers"
	"go-ai-service/internal/metrics"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/redis/go-redis/v9"
)

const (
	windowSize             = 50
	anomalyThreshold       = 2.0
	listenAddr             = ":8080"
	adminAddr              = "127.0.0.1:6060"
	defaultRedisAddr       = "localhost:6379"
	defaultCacheTTLSeconds = 1
	shutdownTimeout        = 5 * time.Second
	metricsRefreshInterval = 5 * time.Second
	redisDialTimeout       = 3 * time.Second
	redisOpTimeout         = 2 * time.Second
	readHeaderTimeout      = 5 * time.Second
	readTimeout            = 10 * time.Second
	writeTimeout           = 10 * time.Second
	idleTimeout            = 60 * time.Second
)

func main() {
	if err := run(); err != nil {
		slog.Error("fatal", "error", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cacheEnabled, err := lookupBool("CACHE_ENABLED", true)
	if err != nil {
		return err
	}
	cacheTTLSeconds, err := lookupPositiveInt("CACHE_TTL_SECONDS", defaultCacheTTLSeconds)
	if err != nil {
		return err
	}
	redisAddr := lookupString("REDIS_ADDR", defaultRedisAddr)

	rdb := redis.NewClient(&redis.Options{
		Addr:         redisAddr,
		DialTimeout:  redisDialTimeout,
		ReadTimeout:  redisOpTimeout,
		WriteTimeout: redisOpTimeout,
		MaxRetries:   2,
	})
	pingCtx, pingCancel := context.WithTimeout(context.Background(), redisDialTimeout)
	if err := rdb.Ping(pingCtx).Err(); err != nil {
		logger.Warn("redis unavailable at startup, continuing in degraded mode", "error", err)
	}
	pingCancel()

	engine, err := analytics.NewEngine(windowSize, anomalyThreshold)
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := metrics.NewMetrics(reg)

	h, err := handlers.NewHandler(rdb, engine, m, logger, time.Duration(cacheTTLSeconds)*time.Second, cacheEnabled)
	if err != nil {
		return err
	}

	signalCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()
	workersCtx, stopWorkers := context.WithCancel(context.Background())
	defer stopWorkers()

	go engine.Run(workersCtx)
	go h.RunWriter(workersCtx)
	go refreshAnalytics(workersCtx, engine, m)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /ingest", h.Ingest)
	mux.HandleFunc("GET /analyze", h.Analyze)
	mux.HandleFunc("GET /health", h.Health)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	srv := &http.Server{
		Addr:              listenAddr,
		Handler:           handlers.WithRequestID(mux),
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
	}
	admin := &http.Server{Addr: adminAddr, Handler: http.DefaultServeMux, ReadHeaderTimeout: readHeaderTimeout}

	errCh := make(chan error, 2)
	go func() {
		logger.Info("http server starting", "addr", listenAddr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	}()
	go func() {
		logger.Info("admin server starting", "addr", adminAddr)
		if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("admin server: %w", err)
		}
	}()

	select {
	case <-signalCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-errCh:
		stopSignals()
		return err
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown failed", "error", err)
	}
	if err := admin.Shutdown(shutdownCtx); err != nil {
		logger.Error("admin server shutdown failed", "error", err)
	}
	stopWorkers()
	return rdb.Close()
}

func refreshAnalytics(ctx context.Context, engine *analytics.Engine, m *metrics.Metrics) {
	ticker := time.NewTicker(metricsRefreshInterval)
	defer ticker.Stop()
	var prevTotal, prevAnomalies int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			total, anomalies := engine.Stats()
			deltaTotal := total - prevTotal
			deltaAnomalies := anomalies - prevAnomalies
			rate := 0.0
			if deltaTotal > 0 {
				rate = float64(deltaAnomalies) / float64(deltaTotal)
			}
			m.SetAnomalyRate(rate)
			m.AddAnomalies(float64(deltaAnomalies))
			prevTotal, prevAnomalies = total, anomalies
		}
	}
}

func lookupString(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}

func lookupBool(key string, fallback bool) (bool, error) {
	value, ok := os.LookupEnv(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return false, fmt.Errorf("invalid %s: %w", key, err)
	}
	return parsed, nil
}

func lookupPositiveInt(key string, fallback int) (int, error) {
	value, ok := os.LookupEnv(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("invalid %s: must be a positive integer", key)
	}
	return parsed, nil
}
