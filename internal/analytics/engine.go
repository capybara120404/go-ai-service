package analytics

import (
	"context"
	"fmt"
	"math"
	"sort"
	"sync"
)

const (
	historyCapacity = 8192
	inputBufferSize = 4096
)

type Engine struct {
	mu           sync.RWMutex
	window       []float64
	windowSize   int
	threshold    float64
	history      []float64
	head         int
	historyLen   int
	last         Result
	totalCount   int64
	anomalyCount int64
	inputCh      chan MetricEvent
}

func NewEngine(windowSize int, threshold float64) (*Engine, error) {
	if windowSize <= 0 {
		return nil, fmt.Errorf("window size must be positive, got %d", windowSize)
	}
	if threshold <= 0 || math.IsNaN(threshold) || math.IsInf(threshold, 0) {
		return nil, fmt.Errorf("threshold must be positive and finite, got %v", threshold)
	}
	return &Engine{
		window:     make([]float64, 0, windowSize),
		windowSize: windowSize,
		threshold:  threshold,
		history:    make([]float64, historyCapacity),
		inputCh:    make(chan MetricEvent, inputBufferSize),
	}, nil
}

func (e *Engine) Run(ctx context.Context) {
	for {
		select {
		case event := <-e.inputCh:
			e.process(event)
		case <-ctx.Done():
			return
		}
	}
}

func (e *Engine) Process(event MetricEvent) bool {
	select {
	case e.inputCh <- event:
		return true
	default:
		return false
	}
}

func (e *Engine) process(event MetricEvent) Result {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.window = append(e.window, event.RPS)
	if len(e.window) > e.windowSize {
		e.window = e.window[1:]
	}

	e.history[e.head] = event.RPS
	e.head = (e.head + 1) % historyCapacity
	if e.historyLen < historyCapacity {
		e.historyLen++
	}

	avg, stdDev := meanStd(e.window)
	zScore := 0.0
	if stdDev > 0 {
		zScore = (event.RPS - avg) / stdDev
	}
	isAnomaly := math.Abs(zScore) > e.threshold

	e.totalCount++
	if isAnomaly {
		e.anomalyCount++
	}

	e.last = Result{
		Timestamp:    event.Timestamp,
		Value:        event.RPS,
		RollingAvg:   avg,
		StdDev:       stdDev,
		ZScore:       zScore,
		IsAnomaly:    isAnomaly,
		WindowSize:   len(e.window),
		AnomalyCount: e.anomalyCount,
		TotalCount:   e.totalCount,
	}
	return e.last
}

func (e *Engine) Summary() Summary {
	e.mu.RLock()
	result := e.last
	sample := make([]float64, e.historyLen)
	copy(sample, e.history[:e.historyLen])
	e.mu.RUnlock()

	sort.Float64s(sample)
	return Summary{
		Result:      result,
		P50:         percentile(sample, 0.50),
		P95:         percentile(sample, 0.95),
		HistorySize: len(sample),
	}
}

func (e *Engine) Stats() (int64, int64) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.totalCount, e.anomalyCount
}

func meanStd(values []float64) (float64, float64) {
	if len(values) == 0 {
		return 0, 0
	}
	var sum float64
	for _, v := range values {
		sum += v
	}
	mean := sum / float64(len(values))
	var sqSum float64
	for _, v := range values {
		d := v - mean
		sqSum += d * d
	}
	return mean, math.Sqrt(sqSum / float64(len(values)))
}

func percentile(sorted []float64, quantile float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	index := int(quantile * float64(len(sorted)-1))
	return sorted[index]
}
