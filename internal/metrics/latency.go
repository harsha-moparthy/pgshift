// Package metrics records the latency distributions this project reports.
//
// Two things here are deliberate and load-bearing.
//
// First, quantiles are exact order statistics over a retained sample, not
// interpolations from histogram buckets. This project's central claim is a
// bounded p99 degradation, and a p99 read off a bucket boundary is an artifact
// of the bucket layout — with 50 ms buckets, "p99 = 50 ms" is what you get
// whether the true value is 26 ms or 74 ms. Every report states both count and
// retained so a reader can see when a quantile was computed over a subsample.
//
// Second, the headline safety number is not a quantile at all: it is
// [Recorder.MaxGap], the longest interval during which no write completed.
// A quantile cannot express downtime. A migration that blocks every writer for
// four seconds and then serves ten thousand queued statements in a burst has an
// excellent p99 — the blocked statements are few relative to the total, and the
// ones that ran during the stall each individually took milliseconds once they
// got their turn. The gap between consecutive completions is what an application
// experiences as an outage, so it is measured directly.
package metrics

import (
	"math"
	"math/rand/v2"
	"sort"
	"sync"
	"time"
)

// DefaultReservoir is the number of samples retained per recorder.
//
// 200,000 float64s is 1.6 MB, which is affordable per phase and large enough
// that a p999 is computed over ~200 real observations rather than extrapolated.
const DefaultReservoir = 200_000

// Recorder accumulates latency samples and completion timestamps.
//
// Safe for concurrent use: the write-hot harness has many goroutines recording
// into one recorder, and a mutex is the right tool at these rates. A lock-free
// sketch would trade the exactness that makes the numbers checkable for
// throughput this project does not need — the harness's bottleneck is Postgres.
type Recorder struct {
	mu sync.Mutex

	samples   []float64
	count     int64
	reservoir int
	rng       *rand.Rand

	sum float64
	min float64
	max float64

	// Gap tracking. lastCompletion is the wall-clock time of the most recent
	// recorded completion; maxGap is the largest interval between two
	// consecutive ones. Both are in play only once the first sample lands, since
	// the interval before any write completed is start-up, not a stall.
	started        bool
	firstAt        time.Time
	lastCompletion time.Time
	maxGap         time.Duration
	maxGapAt       time.Time

	errors map[string]int64
}

// NewRecorder returns a recorder retaining at most reservoir samples.
//
// seed makes reservoir replacement reproducible. Two runs with the same seed and
// the same arrival order compute identical quantiles, which is what allows a
// reported number to be re-derived rather than merely re-approximated.
func NewRecorder(reservoir int, seed uint64) *Recorder {
	if reservoir <= 0 {
		reservoir = DefaultReservoir
	}
	return &Recorder{
		samples:   make([]float64, 0, min(reservoir, 4096)),
		reservoir: reservoir,
		rng:       rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)),
		min:       math.Inf(1),
		max:       math.Inf(-1),
		errors:    make(map[string]int64),
	}
}

// Record adds one completed operation: its latency, and the wall-clock instant
// it completed.
//
// completedAt is passed in rather than read from the clock here so that a caller
// which already timed the operation reports the same instant it measured, and so
// tests can drive the gap logic deterministically.
func (r *Recorder) Record(latency time.Duration, completedAt time.Time) {
	ms := float64(latency) / float64(time.Millisecond)

	r.mu.Lock()
	defer r.mu.Unlock()

	r.count++
	r.sum += ms
	if ms < r.min {
		r.min = ms
	}
	if ms > r.max {
		r.max = ms
	}

	if !r.started {
		r.started = true
		r.firstAt = completedAt
		r.lastCompletion = completedAt
	} else if completedAt.After(r.lastCompletion) {
		// Only advance on a later timestamp. Concurrent goroutines can record
		// out of order, and taking the gap from an out-of-order sample would
		// invent a negative interval and then a spurious large one on the next
		// in-order sample.
		if gap := completedAt.Sub(r.lastCompletion); gap > r.maxGap {
			r.maxGap = gap
			r.maxGapAt = r.lastCompletion
		}
		r.lastCompletion = completedAt
	}

	// Reservoir sampling with uniform replacement (Vitter's Algorithm R).
	//
	// Uniform replacement rather than keep-the-first-N: keeping the first N
	// would make every reported quantile a measurement of the warm-up, which for
	// this workload is when the connection pool is cold and the table is not yet
	// in shared_buffers — the least representative window there is.
	if len(r.samples) < r.reservoir {
		r.samples = append(r.samples, ms)
		return
	}
	if j := r.rng.Int64N(r.count); j < int64(r.reservoir) {
		r.samples[j] = ms
	}
}

// RecordError counts a failed operation by class.
//
// Errors are counted, never recorded as latencies. A statement that failed after
// 4 ms did not take 4 ms to succeed, and mixing the two makes a failing workload
// look fast — which is precisely the direction that would flatter a migration
// that is breaking writes.
func (r *Recorder) RecordError(class string) {
	r.mu.Lock()
	r.errors[class]++
	r.mu.Unlock()
}

// Errors returns a copy of the error counts.
//
// A copy, not the live map: handing out the internal map lets a caller read it
// while another goroutine writes (a race the detector would catch) and lets a
// caller mutate the recorder's state through what reads as an accessor.
func (r *Recorder) Errors() map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int64, len(r.errors))
	for k, v := range r.errors {
		out[k] = v
	}
	return out
}

// Count returns the number of recorded successes.
func (r *Recorder) Count() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.count
}

// Summary is a rendered latency distribution. All durations are milliseconds.
type Summary struct {
	Count    int64   `json:"count"`
	Retained int     `json:"retained"`
	MinMS    float64 `json:"min_ms"`
	P50MS    float64 `json:"p50_ms"`
	P90MS    float64 `json:"p90_ms"`
	P99MS    float64 `json:"p99_ms"`
	P999MS   float64 `json:"p999_ms"`
	MaxMS    float64 `json:"max_ms"`
	MeanMS   float64 `json:"mean_ms"`

	// MaxGapMS is the longest interval with no completion — the downtime
	// measure. See the package doc for why a quantile cannot express this.
	MaxGapMS float64 `json:"max_gap_ms"`
	// WindowMS is wall-clock from first to last completion, so a reader can see
	// what fraction of the run the max gap represents.
	WindowMS float64 `json:"window_ms"`

	Errors map[string]int64 `json:"errors,omitempty"`
}

// Summarize computes the distribution. Safe to call while recording continues,
// though the result is then a snapshot of an evolving sample.
func (r *Recorder) Summarize() Summary {
	r.mu.Lock()
	defer r.mu.Unlock()

	s := Summary{
		Count:    r.count,
		Retained: len(r.samples),
		MaxGapMS: float64(r.maxGap) / float64(time.Millisecond),
	}
	if len(r.errors) > 0 {
		s.Errors = make(map[string]int64, len(r.errors))
		for k, v := range r.errors {
			s.Errors[k] = v
		}
	}
	if r.count == 0 {
		return s
	}
	if r.started {
		s.WindowMS = float64(r.lastCompletion.Sub(r.firstAt)) / float64(time.Millisecond)
	}
	s.MinMS = round3(r.min)
	s.MaxMS = round3(r.max)
	s.MeanMS = round3(r.sum / float64(r.count))

	sorted := make([]float64, len(r.samples))
	copy(sorted, r.samples)
	sort.Float64s(sorted)
	s.P50MS = round3(quantile(sorted, 0.50))
	s.P90MS = round3(quantile(sorted, 0.90))
	s.P99MS = round3(quantile(sorted, 0.99))
	s.P999MS = round3(quantile(sorted, 0.999))
	return s
}

// quantile returns the nearest-rank order statistic of a sorted slice.
//
// Nearest-rank, not linear interpolation between neighbours: an interpolated
// quantile reports a value that no operation actually took. For a latency claim
// that matters — "p99 = 3.2 ms" should mean some real statement took 3.2 ms, not
// that 3.2 lies between two observations.
func quantile(sorted []float64, q float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return sorted[0]
	}
	// ceil(q*n) - 1, clamped. This is the definition where p50 of [1,2] is 1
	// (the lower of the two) rather than 1.5.
	idx := int(math.Ceil(q*float64(n))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= n {
		idx = n - 1
	}
	return sorted[idx]
}

func round3(v float64) float64 {
	if math.IsInf(v, 0) || math.IsNaN(v) {
		return 0
	}
	return math.Round(v*1000) / 1000
}
