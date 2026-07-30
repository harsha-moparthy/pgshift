package metrics

import (
	"math"
	"testing"
	"time"
)

func TestQuantileNearestRank(t *testing.T) {
	// Nearest-rank, not interpolation: every reported quantile must be a value
	// some operation actually took.
	sorted := []float64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	cases := map[float64]float64{
		0.50: 5, // ceil(0.5*10)-1 = 4 -> sorted[4] = 5
		0.90: 9,
		0.99: 10,
		1.0:  10,
	}
	for q, want := range cases {
		if got := quantile(sorted, q); got != want {
			t.Errorf("quantile(%.2f) = %v, want %v", q, got, want)
		}
	}
	// Every quantile is a member of the input, never an interpolated value.
	for _, q := range []float64{0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99} {
		v := quantile(sorted, q)
		if v != math.Trunc(v) {
			t.Errorf("quantile(%.2f) = %v is interpolated, not an order statistic", q, v)
		}
	}
}

func TestMaxGapMeasuresStall(t *testing.T) {
	// The headline safety number is a gap, not a quantile. A run where every
	// operation is fast but there is one long silence must report that silence.
	r := NewRecorder(1000, 1)
	base := time.Unix(1_700_000_000, 0)
	// Ten fast completions 10ms apart, then a 4-second gap, then more.
	at := base
	for i := 0; i < 10; i++ {
		r.Record(time.Millisecond, at)
		at = at.Add(10 * time.Millisecond)
	}
	at = at.Add(4 * time.Second) // the stall
	for i := 0; i < 10; i++ {
		r.Record(time.Millisecond, at)
		at = at.Add(10 * time.Millisecond)
	}
	s := r.Summarize()
	// p99 is tiny (every op took 1ms) but the gap caught the outage.
	if s.P99MS > 2 {
		t.Errorf("p99 should be ~1ms (every op was fast), got %v", s.P99MS)
	}
	if s.MaxGapMS < 3900 || s.MaxGapMS > 4100 {
		t.Errorf("max gap should be ~4000ms (the stall), got %v — this is the number a quantile cannot express",
			s.MaxGapMS)
	}
}

func TestGapIgnoresOutOfOrderTimestamps(t *testing.T) {
	// Concurrent workers can record out of order; a gap computed from an
	// out-of-order sample would invent a negative interval then a spurious large
	// one. Only later timestamps advance the gap tracker.
	r := NewRecorder(1000, 1)
	base := time.Unix(1_700_000_000, 0)
	r.Record(time.Millisecond, base)
	r.Record(time.Millisecond, base.Add(5*time.Millisecond))
	r.Record(time.Millisecond, base.Add(2*time.Millisecond)) // out of order, earlier
	r.Record(time.Millisecond, base.Add(7*time.Millisecond))
	s := r.Summarize()
	// The largest legitimate forward gap is 5ms (base -> base+5). The out-of-order
	// sample must not create a phantom gap.
	if s.MaxGapMS > 5.001 {
		t.Errorf("out-of-order timestamp created a phantom gap: max gap %v, want <= 5ms", s.MaxGapMS)
	}
}

func TestErrorsCountedNotTimed(t *testing.T) {
	// A failed op is counted by class, never recorded as a latency — mixing them
	// makes a failing workload look fast.
	r := NewRecorder(1000, 1)
	r.Record(10*time.Millisecond, time.Unix(1_700_000_000, 0))
	r.RecordError("lock_timeout")
	r.RecordError("lock_timeout")
	if r.Count() != 1 {
		t.Errorf("Count should be 1 success, got %d", r.Count())
	}
	if got := r.Errors()["lock_timeout"]; got != 2 {
		t.Errorf("expected 2 lock_timeout errors, got %d", got)
	}
	// Errors() returns a copy; mutating it must not affect the recorder.
	r.Errors()["lock_timeout"] = 999
	if r.Errors()["lock_timeout"] != 2 {
		t.Error("Errors() handed out a live map — a read leaked write access")
	}
}
