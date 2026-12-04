package analytics

import (
	"math"
	"math/rand"
	"testing"
)

func newTestEngine(t *testing.T) *Engine {
	t.Helper()
	engine, err := NewEngine(50, 2.0)
	if err != nil {
		t.Fatalf("engine construction failed: %v", err)
	}
	return engine
}

func TestAccuracyMAPE(t *testing.T) {
	engine := newTestEngine(t)
	rng := rand.New(rand.NewSource(42))

	for i := 0; i < 50; i++ {
		engine.process(MetricEvent{Timestamp: int64(i), RPS: 100 + rng.NormFloat64()*2})
	}

	const samples = 500
	var apeSum float64
	for i := 0; i < samples; i++ {
		actual := 100 + 10*math.Sin(float64(i)/10) + rng.NormFloat64()*2
		predicted, _ := meanStd(engine.window)
		engine.process(MetricEvent{Timestamp: int64(50 + i), RPS: actual})
		apeSum += math.Abs(actual-predicted) / math.Abs(actual) * 100
	}

	mape := apeSum / samples
	accuracy := 100 - mape
	t.Logf("MAPE=%.2f%%, accuracy=%.2f%%", mape, accuracy)
	if accuracy <= 70 {
		t.Fatalf("accuracy %.2f%% is below required 70%%", accuracy)
	}
}

func TestAnomalyDetection(t *testing.T) {
	engine := newTestEngine(t)
	for i := 0; i < 60; i++ {
		engine.process(MetricEvent{Timestamp: int64(i), RPS: 100})
	}
	result := engine.process(MetricEvent{Timestamp: 60, RPS: 500})
	t.Logf("spike z_score=%.2f, is_anomaly=%v", result.ZScore, result.IsAnomaly)
	if !result.IsAnomaly || result.ZScore <= 2 {
		t.Fatalf("spike 500 over baseline 100 was not detected: z=%.2f", result.ZScore)
	}
}

func TestFalsePositiveRate(t *testing.T) {
	engine := newTestEngine(t)
	rng := rand.New(rand.NewSource(7))

	const samples = 2000
	anomalies := 0
	for i := 0; i < samples; i++ {
		result := engine.process(MetricEvent{Timestamp: int64(i), RPS: 100 + rng.NormFloat64()*5})
		if result.IsAnomaly {
			anomalies++
		}
	}

	rate := float64(anomalies) / samples
	t.Logf("false_positive_rate=%.2f%%", rate*100)
	if rate >= 0.10 {
		t.Fatalf("false positive rate %.2f%% exceeds 10%%", rate*100)
	}
}

func TestRollingWindow(t *testing.T) {
	engine := newTestEngine(t)
	var result Result
	for i := 0; i < 100; i++ {
		result = engine.process(MetricEvent{Timestamp: int64(i), RPS: float64(i)})
	}
	if result.WindowSize != 50 {
		t.Fatalf("window size = %d, want 50", result.WindowSize)
	}
	if math.Abs(result.RollingAvg-74.5) > 1e-9 {
		t.Fatalf("rolling avg = %.4f, want 74.5", result.RollingAvg)
	}
}
