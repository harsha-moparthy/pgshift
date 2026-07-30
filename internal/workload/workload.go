// Package workload is the write-hot harness: sustained production-shaped writes
// against the table being migrated, with per-phase latency attribution.
//
// This is the instrument, and the honesty of every number in this project depends
// on it. Three properties matter.
//
// # It measures what an application experiences, not what the server reports
//
// Latency is timed around the client's round trip — including connection wait,
// lock wait and commit — because that is what a user-facing request pays.
// pg_stat_statements' mean_exec_time excludes the lock wait entirely, which is the
// component a migration adds.
//
// # The stall is measured as a gap, not as a quantile
//
// See [metrics.Recorder]: a migration that blocks all writers for four seconds and
// then drains the queue has an excellent p99, because the blocked statements are a
// small fraction of the run and each ran quickly once unblocked. The gap between
// consecutive commits is what downtime actually is.
//
// # Phases are attributed by tagging, not by wall-clock slicing
//
// Each operation records which migration phase was in effect when it COMPLETED,
// read from an atomic the migration driver updates. Slicing a single latency
// series by timestamps afterwards would attribute an operation that began during
// backfill and finished during cutover to whichever boundary the arithmetic fell
// on — and those are precisely the operations that carry the cutover stall.
package workload

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/metrics"
	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// Op is the kind of write a worker performs.
type Op string

const (
	OpInsert Op = "insert"
	OpUpdate Op = "update"
	OpSelect Op = "select"
)

// Config describes the synthetic production workload.
type Config struct {
	// Workers is the number of concurrent connections issuing writes.
	Workers int
	// TargetRPS is the aggregate offered rate across all workers. Zero means
	// unthrottled (as fast as the workers can go).
	//
	// A fixed offered rate is what makes the before/after comparison meaningful:
	// under an unthrottled workload the client backs off automatically when the
	// server slows, so a migration that degrades the server shows up as reduced
	// throughput with FLAT latency — the degradation hides in a number nobody
	// reads as degradation. Holding the offered rate constant forces the impact
	// into the latency distribution where it is visible.
	TargetRPS int
	// UpdateShare is the fraction of operations that are UPDATEs (0..1). The rest
	// split between INSERT and SELECT.
	//
	// UPDATE is the interesting op: it is the one the dual-write trigger runs on
	// existing rows, the one that contends with the backfill's row locks, and the
	// one whose absence makes a broken trigger (FaultSkipUpdate) invisible.
	UpdateShare float64
	// SelectShare is the fraction that are SELECTs.
	SelectShare float64
	// Table, KeyColumn and ValueColumn identify what to write.
	Schema      string
	Table       string
	KeyColumn   string
	ValueColumn string
	// MaxKey bounds the key space UPDATEs and SELECTs address. Writes spread over
	// the whole existing table rather than clustering on recent rows, because
	// clustering would let the backfill and the workload occupy disjoint key
	// ranges and never contend — measuring an interference that was arranged not
	// to happen.
	MaxKey int64
	// Seed makes the workload reproducible.
	Seed uint64
}

// Validate checks the workload configuration.
func (c Config) Validate() error {
	if c.Workers <= 0 {
		return errors.New("workload: workers must be positive")
	}
	if c.UpdateShare < 0 || c.SelectShare < 0 || c.UpdateShare+c.SelectShare > 1 {
		return fmt.Errorf("workload: update_share (%.2f) + select_share (%.2f) must be within [0,1]",
			c.UpdateShare, c.SelectShare)
	}
	if c.MaxKey <= 0 {
		return errors.New("workload: max_key must be positive")
	}
	return nil
}

// Harness runs the workload.
type Harness struct {
	cfg  Config
	dial func(context.Context) (*pgwire.Conn, error)
	log  func(string, ...any)

	// phase is the migration phase label applied to completing operations. Stored
	// as an atomic pointer so a worker reads a consistent string without a lock on
	// the hot path.
	phase atomic.Pointer[string]

	mu      sync.Mutex
	byPhase map[string]*phaseRec
	overall *metrics.Recorder

	// recent is a small ring of the newest latencies, used as the live p99 signal
	// the backfill throttles on. Separate from the recorders because the throttle
	// needs "how are writes doing RIGHT NOW", and a recorder's p99 over the whole
	// run is dominated by history — a throttle reading it would keep responding to
	// a spike that ended minutes ago.
	recentMu  sync.Mutex
	recent    []time.Duration
	recentIdx int

	stop atomic.Bool
}

type phaseRec struct {
	rec     *metrics.Recorder
	byOp    map[Op]*metrics.Recorder
	insertN int64
	updateN int64
	selectN int64
}

// New returns a Harness. dial is called once per worker.
func New(cfg Config, dial func(context.Context) (*pgwire.Conn, error), log func(string, ...any)) (*Harness, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = func(string, ...any) {}
	}
	h := &Harness{
		cfg:     cfg,
		dial:    dial,
		log:     log,
		byPhase: make(map[string]*phaseRec),
		overall: metrics.NewRecorder(metrics.DefaultReservoir, cfg.Seed),
		recent:  make([]time.Duration, 512),
	}
	initial := "baseline"
	h.phase.Store(&initial)
	return h, nil
}

// SetPhase changes the label applied to subsequently-completing operations.
func (h *Harness) SetPhase(p string) {
	s := p
	h.phase.Store(&s)
	h.log("workload: phase -> %s", p)
}

// Phase returns the current label.
func (h *Harness) Phase() string { return *h.phase.Load() }

// P99 returns the p99 of the most recent window, for the backfill's throttle.
//
// The second return value distinguishes "no data yet" from "p99 is zero". A
// throttle that reads an empty window as zero concludes the workload is healthy
// before a single write has completed.
func (h *Harness) P99() (time.Duration, bool) {
	h.recentMu.Lock()
	defer h.recentMu.Unlock()
	vals := make([]time.Duration, 0, len(h.recent))
	for _, v := range h.recent {
		if v > 0 {
			vals = append(vals, v)
		}
	}
	if len(vals) < 20 {
		// Too few samples for a p99 to mean anything. Reporting one anyway would
		// have the throttle reacting to the slowest of five observations.
		return 0, false
	}
	// Insertion sort over at most 512 elements, called at most once per chunk.
	for i := 1; i < len(vals); i++ {
		for j := i; j > 0 && vals[j] < vals[j-1]; j-- {
			vals[j], vals[j-1] = vals[j-1], vals[j]
		}
	}
	idx := (len(vals)*99)/100 - 1
	if idx < 0 {
		idx = 0
	}
	return vals[idx], true
}

func (h *Harness) recordRecent(d time.Duration) {
	h.recentMu.Lock()
	h.recent[h.recentIdx] = d
	h.recentIdx = (h.recentIdx + 1) % len(h.recent)
	h.recentMu.Unlock()
}

func (h *Harness) recorderFor(phase string, op Op) (*metrics.Recorder, *metrics.Recorder, *phaseRec) {
	h.mu.Lock()
	defer h.mu.Unlock()
	pr, ok := h.byPhase[phase]
	if !ok {
		pr = &phaseRec{
			rec:  metrics.NewRecorder(metrics.DefaultReservoir, h.cfg.Seed^uint64(len(h.byPhase)+1)),
			byOp: make(map[Op]*metrics.Recorder),
		}
		h.byPhase[phase] = pr
	}
	or, ok := pr.byOp[op]
	if !ok {
		or = metrics.NewRecorder(50_000, h.cfg.Seed^uint64(len(op)))
		pr.byOp[op] = or
	}
	return pr.rec, or, pr
}

// Run drives the workload until ctx is cancelled or Stop is called.
//
// Returns when every worker has exited. An error is returned only for a failure
// to start (a worker that cannot connect); per-operation failures are counted in
// the recorders, because a workload that aborts on the first error would stop
// measuring at exactly the moment the migration started hurting.
func (h *Harness) Run(ctx context.Context) error {
	conns := make([]*pgwire.Conn, 0, h.cfg.Workers)
	defer func() {
		for _, c := range conns {
			c.Close()
		}
	}()
	for i := 0; i < h.cfg.Workers; i++ {
		c, err := h.dial(ctx)
		if err != nil {
			return fmt.Errorf("workload: worker %d connect: %w", i, err)
		}
		conns = append(conns, c)
	}

	// Per-worker offered rate. Dividing the aggregate target across workers rather
	// than running one shared rate limiter avoids a contended token bucket
	// becoming the thing that shapes the latency distribution.
	var perWorkerInterval time.Duration
	if h.cfg.TargetRPS > 0 {
		perWorkerInterval = time.Duration(float64(time.Second) /
			(float64(h.cfg.TargetRPS) / float64(h.cfg.Workers)))
	}

	var wg sync.WaitGroup
	for i, c := range conns {
		wg.Add(1)
		go func(id int, conn *pgwire.Conn) {
			defer wg.Done()
			h.worker(ctx, id, conn, perWorkerInterval)
		}(i, c)
	}
	wg.Wait()
	return nil
}

// Stop asks the workers to finish.
func (h *Harness) Stop() { h.stop.Store(true) }

func (h *Harness) worker(ctx context.Context, id int, conn *pgwire.Conn, interval time.Duration) {
	p := h.cfg
	rng := rand.New(rand.NewPCG(p.Seed, uint64(id)*0x9e3779b97f4a7c15+1))

	table := pgwire.QuoteQualified(p.Schema, p.Table)
	keyCol := pgwire.QuoteIdent(p.KeyColumn)
	valCol := pgwire.QuoteIdent(p.ValueColumn)

	updateSQL := fmt.Sprintf("UPDATE %s SET %s = $1, updated_at = now() WHERE %s = $2",
		table, valCol, keyCol)
	insertSQL := fmt.Sprintf("INSERT INTO %s (%s, updated_at) VALUES ($1, now())", table, valCol)
	selectSQL := fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1", valCol, table, keyCol)

	// Phase stagger: workers do not all fire at the same instant, which would
	// produce a synthetic thundering herd whose queueing delay is an artifact of
	// the harness rather than of the migration.
	if interval > 0 {
		stagger := time.Duration(rng.Int64N(int64(interval) + 1))
		if err := sleepCtx(ctx, stagger); err != nil {
			return
		}
	}

	next := time.Now()
	for {
		if h.stop.Load() || ctx.Err() != nil {
			return
		}
		if interval > 0 {
			next = next.Add(interval)
			// A worker that fell behind does NOT try to catch up by firing
			// back-to-back: catching up converts a stall into a burst, and the
			// burst's queueing delay would be counted as latency the migration
			// caused. Resetting the schedule keeps the offered rate honest about
			// what it managed to offer.
			if d := time.Until(next); d > 0 {
				if err := sleepCtx(ctx, d); err != nil {
					return
				}
			} else if d < -interval*10 {
				next = time.Now()
			}
		}

		op := OpInsert
		r := rng.Float64()
		switch {
		case r < p.UpdateShare:
			op = OpUpdate
		case r < p.UpdateShare+p.SelectShare:
			op = OpSelect
		}

		phase := *h.phase.Load()
		start := time.Now()
		var err error
		switch op {
		case OpUpdate:
			key := rng.Int64N(p.MaxKey) + 1
			val := rng.Int64N(2_000_000_000)
			_, err = conn.ExecParams(ctx, updateSQL, val, key)
		case OpInsert:
			val := rng.Int64N(2_000_000_000)
			_, err = conn.ExecParams(ctx, insertSQL, val)
		case OpSelect:
			key := rng.Int64N(p.MaxKey) + 1
			_, err = conn.QueryParams(ctx, selectSQL, key)
		}
		done := time.Now()
		latency := done.Sub(start)

		phaseRecorder, opRecorder, pr := h.recorderFor(phase, op)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			class := classify(err)
			phaseRecorder.RecordError(class)
			opRecorder.RecordError(class)
			h.overall.RecordError(class)
			// A connection that has hit a protocol error is not reusable — the
			// byte stream is out of sync — so the worker exits rather than
			// producing garbage measurements from a desynchronised connection.
			if errors.Is(err, pgwire.ErrProtocol) {
				h.log("workload: worker %d exiting on protocol error: %v", id, err)
				return
			}
			continue
		}
		phaseRecorder.Record(latency, done)
		opRecorder.Record(latency, done)
		h.overall.Record(latency, done)
		h.recordRecent(latency)

		h.mu.Lock()
		switch op {
		case OpInsert:
			pr.insertN++
		case OpUpdate:
			pr.updateN++
		case OpSelect:
			pr.selectN++
		}
		h.mu.Unlock()
	}
}

// classify buckets an error for reporting.
//
// SQLSTATE-based, with a named bucket per condition that means something
// different operationally. A single "errors: 412" count would hide the one
// distinction that matters most: whether the failures are the migration blocking
// writers (lock_timeout, deadlock) or the migration having broken them (not-null
// violation, undefined column — a schema change the application cannot survive).
func classify(err error) string {
	switch code := pgwire.SQLState(err); code {
	case "":
		if errors.Is(err, pgwire.ErrProtocol) {
			return "protocol"
		}
		return "transport"
	case pgwire.SQLStateLockNotAvailable:
		return "lock_timeout"
	case pgwire.SQLStateQueryCanceled:
		return "statement_timeout"
	case pgwire.SQLStateDeadlockDetected:
		return "deadlock"
	case pgwire.SQLStateUndefinedColumn, pgwire.SQLStateUndefinedTable:
		// The loudest possible signal that a migration broke the application's
		// contract: its SQL no longer matches the schema.
		return "schema_broken"
	case pgwire.SQLStateNumericValueOutOfRange:
		return "value_out_of_range"
	case pgwire.SQLStateNotNullViolation:
		return "not_null_violation"
	default:
		return "sqlstate_" + code
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// PhaseReport is the measured impact of one migration phase.
type PhaseReport struct {
	Phase   string                     `json:"phase"`
	Overall metrics.Summary            `json:"overall"`
	Inserts int64                      `json:"inserts"`
	Updates int64                      `json:"updates"`
	Selects int64                      `json:"selects"`
	ByOp    map[string]metrics.Summary `json:"by_op,omitempty"`
}

// Report renders per-phase and overall summaries.
func (h *Harness) Report() (map[string]PhaseReport, metrics.Summary) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make(map[string]PhaseReport, len(h.byPhase))
	for phase, pr := range h.byPhase {
		byOp := make(map[string]metrics.Summary, len(pr.byOp))
		for op, rec := range pr.byOp {
			byOp[string(op)] = rec.Summarize()
		}
		out[phase] = PhaseReport{
			Phase:   phase,
			Overall: pr.rec.Summarize(),
			Inserts: pr.insertN,
			Updates: pr.updateN,
			Selects: pr.selectN,
			ByOp:    byOp,
		}
	}
	return out, h.overall.Summarize()
}
