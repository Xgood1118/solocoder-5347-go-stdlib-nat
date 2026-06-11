package server

import (
	"sync/atomic"
	"time"
)

type Stats struct {
	ActiveTunnels  int64
	TotalRequests  int64
	TotalErrors    int64
	TotalLatencyNs int64
}

func NewStats() *Stats {
	return &Stats{}
}

func (s *Stats) IncTunnels() {
	atomic.AddInt64(&s.ActiveTunnels, 1)
}

func (s *Stats) DecTunnels() {
	atomic.AddInt64(&s.ActiveTunnels, -1)
}

func (s *Stats) GetActiveTunnels() int64 {
	return atomic.LoadInt64(&s.ActiveTunnels)
}

func (s *Stats) IncRequests() {
	atomic.AddInt64(&s.TotalRequests, 1)
}

func (s *Stats) GetTotalRequests() int64 {
	return atomic.LoadInt64(&s.TotalRequests)
}

func (s *Stats) IncErrors() {
	atomic.AddInt64(&s.TotalErrors, 1)
}

func (s *Stats) GetTotalErrors() int64 {
	return atomic.LoadInt64(&s.TotalErrors)
}

func (s *Stats) RecordLatency(d time.Duration) {
	atomic.AddInt64(&s.TotalLatencyNs, int64(d))
}

func (s *Stats) GetAvgLatencyMs() float64 {
	requests := atomic.LoadInt64(&s.TotalRequests)
	latency := atomic.LoadInt64(&s.TotalLatencyNs)
	if requests == 0 {
		return 0
	}
	return float64(latency) / float64(requests) / 1e6
}
