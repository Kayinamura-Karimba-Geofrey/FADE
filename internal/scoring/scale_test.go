package scoring

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Kayinamura-Karimba-Geofrey/FADE/internal/features"
)

func TestRollingThresholdsAndExpiry(t *testing.T) {
	now := time.Unix(10, 0)
	for _, tc := range []struct {
		slow, failed int
		reason       string
	}{{4, 20, ""}, {5, 0, "p95"}, {0, 21, "error_ratio"}} {
		c := New(Config{Now: func() time.Time { return now }, BreakerThreshold: 200})
		for i := range 100 {
			latency := 30 * time.Millisecond
			if i >= 100-tc.slow {
				latency++
			}
			c.record(i < 100-tc.failed, latency)
		}
		if _, reason := c.rollingTrippedLocked(); reason != tc.reason {
			t.Fatalf("%+v got %s", tc, reason)
		}
		now = now.Add(10 * time.Second)
		c.record(true, 0)
		if len(c.samples) != 1 || c.slow != 0 || c.failures != 0 {
			t.Fatal("expired samples retained")
		}
	}
}

func TestCancelledBatchSkipped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	new(microBatcher).flush([]*batchCall{{ctx: ctx}})
	if maxWorkers(0) != 1 || maxWorkers(100) != 16 {
		t.Fatal("invalid bounds")
	}
}

func TestTwoConcurrentBatches(t *testing.T) {
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req batchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		started <- struct{}{}
		<-release
		var resp batchResponse
		for _, item := range req.Items {
			resp.Results = append(resp.Results, ScoreResponse{MLScore: int(item.Features["velocity_1m"].(float64))})
		}
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()
	c := New(Config{BaseURL: server.URL, BatchSize: 2, BatchWorkers: 2, BatchWindow: time.Second, Timeout: 5 * time.Second})
	done := make(chan bool, 4)
	for i := range 4 {
		go func() {
			res, err := c.Score(context.Background(), &features.FeatureVector{Velocity1m: int64(i)})
			done <- err == nil && res.MLScore != nil && *res.MLScore == i
		}()
	}
	for range 2 {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			close(release)
			t.Fatal("batch calls did not overlap")
		}
	}
	close(release)
	for range 4 {
		if !<-done {
			t.Fatal("wrong per-request result")
		}
	}
}

func BenchmarkRollingWindow(b *testing.B) {
	now := time.Unix(10, 0)
	c := New(Config{Now: func() time.Time { return now }})
	record := func() {
		now = now.Add(100 * time.Microsecond)
		c.record(true, 10*time.Millisecond)
	}
	for range 100000 {
		record()
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		record()
	}
}
