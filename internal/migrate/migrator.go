package migrate

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// Migrator executes one plan.
type Migrator struct {
	conn *pgwire.Conn
	plan *Plan

	// replica is a read connection to a streaming standby, used by the verifier
	// to compare the primary's source against the replica's shadow across the
	// replication lag boundary. Nil selects the single-node intra-row verifier;
	// the two are genuinely different guarantees, so which one ran is reported in
	// VerifyResult.Mode rather than hidden.
	replica *pgwire.Conn

	// lagFn reports current replication lag. Nil means no lag signal, which is
	// correct for a single-node deployment and must be distinguishable from
	// "lag is zero" — a tool that treats an unavailable signal as zero throttles
	// on nothing while reporting that it is throttling.
	lagFn func(context.Context) (time.Duration, error)

	// latencyFn reports the production write p99 the harness is observing. Also
	// nil-able, with the same reasoning.
	latencyFn func() (time.Duration, bool)

	fault TriggerFault
	log   func(string, ...any)

	// dryRun prints DDL instead of executing it.
	dryRun bool

	stats Stats
}

// Stats are counters this migration produced. Every field is a fact a reader can
// check against the database afterwards.
type Stats struct {
	ChunksApplied  int64 `json:"chunks_applied"`
	RowsBackfilled int64 `json:"rows_backfilled"`
	ChunkRetries   int64 `json:"chunk_retries"`
	LockYields     int64 `json:"lock_yields"`
	// ThrottleSleeps counts every inter-chunk pause, including the fixed floor.
	ThrottleSleeps int64 `json:"throttle_sleeps"`
	ThrottleMS     int64 `json:"throttle_total_ms"`
	// ThrottleBackoffs counts only the pauses where the throttle actually ENGAGED
	// — sleep above the floor because a signal was over target. This is the number
	// that distinguishes "the throttle responded to lag" from "the backfill paused
	// its configured floor between chunks anyway", which the total sleep conflates.
	ThrottleBackoffs int64 `json:"throttle_backoffs"`
	MaxObservedLag   int64 `json:"max_observed_lag_ms"`

	VerifyChunks   int64 `json:"verify_chunks"`
	VerifyRows     int64 `json:"verify_rows"`
	VerifyRechecks int64 `json:"verify_rechecks"`
	// VerifyChanged is the number of rows the verifier found differing between the
	// primary and the replica because the replica had not yet replayed the
	// primary's version — a difference the xmin fence attributed to replication
	// lag and re-checked rather than reporting as a mismatch. It is the evidence
	// that the re-check machinery was exercised across a real lag boundary: zero of
	// them means the replica was caught up throughout and the "correct under
	// concurrent writes" claim would be about a condition that did not occur.
	VerifyChanged   int64 `json:"verify_transient_diffs"`
	VerifyMismatch  int64 `json:"verify_mismatches"`
	CutoverAttempts int64 `json:"cutover_attempts"`
	CutoverLockMS   int64 `json:"cutover_lock_hold_ms"`
}

// Option configures a Migrator.
type Option func(*Migrator)

// WithLagSignal supplies the replication-lag probe used by the adaptive throttle.
func WithLagSignal(f func(context.Context) (time.Duration, error)) Option {
	return func(m *Migrator) { m.lagFn = f }
}

// WithLatencySignal supplies the production write-latency probe.
func WithLatencySignal(f func() (time.Duration, bool)) Option {
	return func(m *Migrator) { m.latencyFn = f }
}

// WithFault installs a deliberately broken dual-write trigger. Used only by the
// fault-injection suite; see [TriggerFault].
func WithFault(f TriggerFault) Option {
	return func(m *Migrator) { m.fault = f }
}

// WithReplica supplies a read connection to a streaming standby, which switches
// the verifier to the cross-node comparison. See [Migrator.Verify].
func WithReplica(c *pgwire.Conn) Option {
	return func(m *Migrator) { m.replica = c }
}

// WithLogger sets the progress logger.
func WithLogger(f func(string, ...any)) Option {
	return func(m *Migrator) { m.log = f }
}

// WithDryRun prints DDL instead of executing it.
func WithDryRun(dry bool) Option {
	return func(m *Migrator) { m.dryRun = dry }
}

// New returns a Migrator for plan on conn.
func New(conn *pgwire.Conn, plan *Plan, opts ...Option) *Migrator {
	m := &Migrator{conn: conn, plan: plan, log: func(string, ...any) {}}
	for _, o := range opts {
		o(m)
	}
	return m
}

// Stats returns a snapshot of the counters.
func (m *Migrator) Stats() Stats { return m.stats }

func (m *Migrator) logf(format string, args ...any) { m.log(format, args...) }

func (m *Migrator) observeLockYield() { atomic.AddInt64(&m.stats.LockYields, 1) }

func (c CutoverConfig) retrySleep() time.Duration {
	if c.RetrySleepMS <= 0 {
		return 500 * time.Millisecond
	}
	return time.Duration(c.RetrySleepMS) * time.Millisecond
}

// sleepCtx sleeps unless the context is cancelled first.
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

// PreflightReport is what the catalog says about the plan's assumptions.
type PreflightReport struct {
	SourceType    string `json:"source_type"`
	SourceNotNull bool   `json:"source_not_null"`
	KeyUnique     bool   `json:"key_unique"`
	KeyNotNull    bool   `json:"key_not_null"`
	ShadowExists  bool   `json:"shadow_exists"`
	TriggerExists bool   `json:"trigger_exists"`
	RecordedPhase Phase  `json:"recorded_phase"`
	EstimatedRows int64  `json:"estimated_rows"`
	ServerVersion string `json:"server_version"`
}

// Preflight verifies every assumption the plan makes against pg_catalog, before
// any DDL runs.
//
// This is where a migration should fail. Every check here corresponds to a
// failure mode that is silent if the check is skipped — not an error later, but a
// migration that reports success having corrupted or skipped data.
func (m *Migrator) Preflight(ctx context.Context) (PreflightReport, error) {
	p := m.plan
	var rep PreflightReport
	rep.ServerVersion = m.conn.Param("server_version")

	src, ok, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, p.Column)
	if err != nil {
		return rep, err
	}
	if !ok {
		return rep, fmt.Errorf("pgshift: column %s.%s.%s does not exist",
			schemaOr(p.Schema), p.Table, p.Column)
	}
	rep.SourceType = src.Type
	rep.SourceNotNull = src.NotNull

	// A generated column cannot be dual-written: assigning to NEW.<generated> in
	// a BEFORE trigger is an error, so the trigger would fail every write. Better
	// to refuse now than to install a trigger that breaks the application.
	if src.Generated {
		return rep, fmt.Errorf("pgshift: %s is a GENERATED column; its value is derived, so a dual-write "+
			"trigger cannot assign to it — migrate the generation expression instead", p.Column)
	}
	if src.Identity {
		return rep, fmt.Errorf("pgshift: %s is an IDENTITY column; changing its type requires also "+
			"rebuilding its sequence, which this tool does not do", p.Column)
	}

	key, ok, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, p.PrimaryKey)
	if err != nil {
		return rep, err
	}
	if !ok {
		return rep, fmt.Errorf("pgshift: primary_key column %s does not exist on %s.%s",
			p.PrimaryKey, schemaOr(p.Schema), p.Table)
	}
	uniq, notNull, err := IsUniqueNotNull(ctx, m.conn, p.Schema, p.Table, p.PrimaryKey)
	if err != nil {
		return rep, err
	}
	rep.KeyUnique, rep.KeyNotNull = uniq, notNull
	if !uniq {
		return rep, fmt.Errorf("pgshift: primary_key %s has no single-column unique index; chunk boundaries "+
			"are key ranges, so duplicate keys spanning a boundary are silently skipped (not an error — "+
			"a backfill that reports success having missed rows)", p.PrimaryKey)
	}
	if !notNull {
		return rep, fmt.Errorf("pgshift: primary_key %s is nullable; range predicates never match NULL, so "+
			"every row with a NULL key would be silently never backfilled", p.PrimaryKey)
	}
	// Restricting the chunk key to integers is a real limitation, stated as one
	// in the README. It is here because the chunking arithmetic and the cursor
	// persistence are integer-typed, and a text or uuid key would need
	// collation-aware ordering — where the danger is that the server's collation
	// and the tool's comparison disagree, which skips rows at chunk boundaries.
	if !isIntegerType(key.Type) {
		return rep, fmt.Errorf("pgshift: primary_key %s is %s; this tool chunks on integer keys only "+
			"(a text key needs collation-aware ordering, and a disagreement between the server's "+
			"collation and the tool's comparison skips rows at chunk boundaries)", p.PrimaryKey, key.Type)
	}

	_, rep.ShadowExists, err = InspectColumn(ctx, m.conn, p.Schema, p.Table, p.ShadowColumnName())
	if err != nil {
		return rep, err
	}
	rep.TriggerExists, err = TriggerExists(ctx, m.conn, p.Schema, p.Table, p.TriggerName())
	if err != nil {
		return rep, err
	}

	st, err := LoadState(ctx, m.conn, p.Name)
	switch {
	case errors.Is(err, ErrNoState):
		rep.RecordedPhase = PhaseNone
	case err != nil:
		return rep, err
	default:
		rep.RecordedPhase = st.Phase
		// The plan file must match the state it is resuming. Someone editing the
		// column or the target type between phases would otherwise have expand's
		// work for one column contracted for another — dropping a column that
		// was never migrated.
		if st.Column != p.Column || st.Table != p.Table || schemaOr(st.Schema) != schemaOr(p.Schema) {
			return rep, fmt.Errorf("pgshift: migration %q is recorded against %s.%s.%s but this plan targets "+
				"%s.%s.%s; refusing to continue a different migration under the same name",
				p.Name, schemaOr(st.Schema), st.Table, st.Column,
				schemaOr(p.Schema), p.Table, p.Column)
		}
		if st.NewType != p.NewType {
			return rep, fmt.Errorf("pgshift: migration %q is recorded with new_type %q but this plan says %q",
				p.Name, st.NewType, p.NewType)
		}
	}

	// reltuples, not count(*). An exact count on a large table is a full scan
	// holding a snapshot for its duration, which for a preflight check is an
	// expensive way to produce a number that is stale the moment it is read. The
	// estimate is labelled as one.
	res, err := m.conn.QueryParams(ctx,
		`SELECT coalesce(cl.reltuples::bigint, -1) FROM pg_class cl
                  JOIN pg_namespace ns ON ns.oid = cl.relnamespace
                 WHERE ns.nspname = $1 AND cl.relname = $2`,
		schemaOr(p.Schema), p.Table)
	if err != nil {
		return rep, err
	}
	if len(res.Rows) == 0 {
		return rep, fmt.Errorf("pgshift: table %s.%s does not exist", schemaOr(p.Schema), p.Table)
	}
	rep.EstimatedRows, _ = res.ScanOneInt64()
	return rep, nil
}

func isIntegerType(t string) bool {
	switch t {
	case "smallint", "integer", "bigint":
		return true
	}
	return false
}

// Backfill copies pre-existing rows into the shadow column in throttled chunks.
//
// The loop's shape is the answer to "how do you rewrite ten million rows without
// anyone noticing":
//
//   - One chunk is one small autocommitted UPDATE over a bounded key range. Each
//     holds row locks only for the rows in that range and only for the duration
//     of that statement, so a production writer touching a row in the current
//     chunk waits milliseconds, and one touching any other row waits not at all.
//     A single UPDATE over the whole table would hold locks on every row it had
//     touched until commit — an ever-growing set — which is why the naive
//     approach blocks writes progressively rather than all at once.
//
//   - The WHERE clause is `shadow IS NULL`, so the backfill is idempotent and
//     resumable, and it never overwrites a value the trigger has already written.
//     That ordering matters: the trigger's value is derived from the row's CURRENT
//     content, while a backfill's is derived from what the row contained when the
//     chunk's snapshot was taken. Overwriting the trigger's value with the
//     backfill's would reintroduce staleness the trigger had just fixed — the
//     lost-update bug, in a migration.
//
//   - Between chunks it sleeps, and the sleep adapts to replication lag and
//     production write latency. A backfill is a WAL generator; without a throttle
//     it can outrun a standby's replay and cost the deployment its failover
//     candidate for the duration.
func (m *Migrator) Backfill(ctx context.Context) error {
	p := m.plan
	shadow := p.ShadowColumnName()

	// The trigger must exist and be enabled BEFORE the backfill runs, and this is
	// checked against the catalog rather than the state row. Backfilling without
	// dual-write produces a shadow column that is correct for rows nobody touched
	// and stale for rows written during the backfill — and verification cannot
	// find those rows, because by the time it compares them the source has
	// changed too and the pair may agree again.
	en, err := TriggerEnabled(ctx, m.conn, p.Schema, p.Table, p.TriggerName())
	if err != nil {
		return fmt.Errorf("pgshift: backfill requires the dual-write trigger: %w", err)
	}
	if en != 'O' && en != 'A' {
		return fmt.Errorf("pgshift: dual-write trigger is %q (not enabled); backfilling now would leave "+
			"rows written during the backfill permanently stale", string(en))
	}

	cursorCol := pgwire.QuoteIdent(p.PrimaryKey)
	shadowCol := pgwire.QuoteIdent(shadow)
	srcRef := "t." + pgwire.QuoteIdent(p.Column)

	// The chunk statement.
	//
	// A sub-select with ORDER BY + LIMIT picks the next N *candidate* rows, and
	// the UPDATE then joins to them. This shape rather than `WHERE key > $1 LIMIT
	// N` because it advances over rows already backfilled by the trigger without
	// re-scanning them: after the trigger has been running a while, large key
	// ranges are already non-NULL, and a range-based loop would spend its time
	// scanning ranges with no work in them.
	//
	// FOR UPDATE SKIP LOCKED on the sub-select is what keeps the backfill from
	// waiting on a production writer. A row currently locked by the application
	// is skipped rather than waited for — and skipping it is safe precisely
	// because that writer's own UPDATE fires the dual-write trigger, so the row
	// gets its shadow value from the writer instead of from the backfill. Without
	// SKIP LOCKED the backfill's chunk would block behind an application
	// transaction, and every later chunk behind that.
	chunkSQL := fmt.Sprintf(`
UPDATE %[1]s AS t
   SET %[2]s = %[3]s
  FROM (SELECT %[4]s AS k FROM %[1]s
         WHERE %[2]s IS NULL AND %[4]s > $1
         ORDER BY %[4]s
         LIMIT %[5]d
         FOR UPDATE SKIP LOCKED) AS c
 WHERE t.%[4]s = c.k
RETURNING t.%[4]s`,
		p.QualifiedTable(), shadowCol, p.CastExpr(srcRef), cursorCol, p.Backfill.ChunkSize)

	if m.dryRun {
		m.logf("dry-run: backfill chunk statement:\n%s", chunkSQL)
		return nil
	}

	// Resume from the persisted cursor. The cursor is a lower bound on keys
	// remaining, not a guarantee: rows below it may have been inserted with NULL
	// shadows in the window between ADD COLUMN and the trigger. The final pass
	// below re-scans from the beginning for exactly that reason.
	cursor := int64(-1)
	if st, err := LoadState(ctx, m.conn, p.Name); err == nil && st.BackfillKey != "" {
		if _, e := fmt.Sscanf(st.BackfillKey, "%d", &cursor); e == nil {
			m.logf("backfill: resuming from key > %d (%d rows previously)", cursor, st.Rows)
			m.stats.RowsBackfilled = st.Rows
		}
	}
	if cursor < 0 {
		// Start below any possible key. Reading the actual minimum would be one
		// more query for no benefit; the first chunk's predicate handles it.
		cursor = -9223372036854775808
	}

	sleep := time.Duration(p.Backfill.SleepMS) * time.Millisecond
	minSleep := sleep
	maxSleep := time.Duration(p.Backfill.MaxSleepMS) * time.Millisecond
	start := time.Now()
	emptyPasses := 0

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		maxKey, n, err := m.applyChunk(ctx, chunkSQL, cursor)
		if err != nil {
			return err
		}
		m.stats.ChunksApplied++
		m.stats.RowsBackfilled += n

		if n == 0 {
			// A pass that updated nothing means either the table is done or every
			// candidate row was SKIP LOCKED. Those are different, and telling
			// them apart requires restarting the scan from the bottom: a cursor
			// that has advanced past skipped rows would report "done" while rows
			// remain NULL.
			emptyPasses++
			if cursor != -9223372036854775808 {
				m.logf("backfill: pass complete at key %d, restarting scan to catch skipped/new rows", cursor)
				cursor = -9223372036854775808
				continue
			}
			// A full scan from the bottom found nothing to do.
			remaining, err := m.countRemaining(ctx)
			if err != nil {
				return err
			}
			if remaining == 0 {
				m.logf("backfill: complete — %d rows in %d chunks over %s (0 remaining, verified by count)",
					m.stats.RowsBackfilled, m.stats.ChunksApplied, time.Since(start).Round(time.Millisecond))
				break
			}
			// Rows remain but the chunk statement claims none are available:
			// every one is locked by a concurrent writer. Backing off and
			// retrying is correct; giving up would report a complete backfill
			// with NULLs still in the column.
			if emptyPasses > 100 {
				return fmt.Errorf("pgshift: backfill stalled with %d rows still NULL after %d empty passes; "+
					"every candidate row is locked by a concurrent transaction", remaining, emptyPasses)
			}
			m.logf("backfill: %d rows still NULL but all candidates locked; backing off (pass %d)",
				remaining, emptyPasses)
			if err := sleepCtx(ctx, 100*time.Millisecond); err != nil {
				return err
			}
			continue
		}
		emptyPasses = 0
		cursor = maxKey

		// Persisting the cursor every chunk would double the write volume of the
		// backfill for a resumption granularity nobody needs. Every 50 chunks
		// bounds the re-work after a crash to 50 chunks, and re-doing a chunk is
		// free because the predicate is `shadow IS NULL`.
		if m.stats.ChunksApplied%50 == 0 {
			if err := SaveState(ctx, m.conn, p, PhaseExpanded, fmt.Sprint(cursor),
				m.stats.RowsBackfilled, "backfill in progress"); err != nil {
				return err
			}
			m.logf("backfill: %d rows, %d chunks, cursor=%d, sleep=%s",
				m.stats.RowsBackfilled, m.stats.ChunksApplied, cursor, sleep.Round(time.Millisecond))
		}

		sleep = m.throttle(ctx, sleep, minSleep, maxSleep)
		if sleep > 0 {
			m.stats.ThrottleSleeps++
			m.stats.ThrottleMS += sleep.Milliseconds()
			// A sleep above the floor means the throttle engaged rather than just
			// pausing its configured minimum between chunks.
			if sleep > minSleep {
				m.stats.ThrottleBackoffs++
			}
			if err := sleepCtx(ctx, sleep); err != nil {
				return err
			}
		}
	}

	return SaveState(ctx, m.conn, p, PhaseBackfilled, fmt.Sprint(cursor), m.stats.RowsBackfilled,
		fmt.Sprintf("backfilled %d rows in %d chunks", m.stats.RowsBackfilled, m.stats.ChunksApplied))
}

// applyChunk runs one chunk, retrying on deadlock or lock timeout.
//
// Returns the highest key touched and the number of rows updated. The highest key
// comes from RETURNING rather than being computed as cursor+ChunkSize, because the
// keys are not dense: computing the next cursor arithmetically skips the gaps'
// worth of real rows that lie beyond it.
func (m *Migrator) applyChunk(ctx context.Context, chunkSQL string, cursor int64) (int64, int64, error) {
	retries := m.plan.Backfill.MaxRetries
	if retries < 0 {
		retries = 0
	}
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		res, err := m.conn.QueryParams(ctx, chunkSQL, cursor)
		if err == nil {
			var maxKey int64 = cursor
			for _, row := range res.Rows {
				var k int64
				if _, e := fmt.Sscanf(string(row[0]), "%d", &k); e == nil && k > maxKey {
					maxKey = k
				}
			}
			return maxKey, int64(len(res.Rows)), nil
		}
		lastErr = err
		if !pgwire.IsRetryable(err) {
			return 0, 0, fmt.Errorf("pgshift: backfill chunk at key > %d: %w", cursor, err)
		}
		m.stats.ChunkRetries++
		// Exponential backoff on contention. A fixed retry interval against a
		// contended row set produces a thundering-herd retry that keeps losing
		// to the same writer.
		backoff := time.Duration(1<<uint(min(attempt, 6))) * 10 * time.Millisecond
		m.logf("backfill: chunk at key > %d hit %s, retry %d/%d after %s",
			cursor, pgwire.SQLState(err), attempt+1, retries, backoff)
		if err := sleepCtx(ctx, backoff); err != nil {
			return 0, 0, err
		}
	}
	return 0, 0, fmt.Errorf("pgshift: backfill chunk at key > %d failed after %d retries: %w",
		cursor, retries, lastErr)
}

// countRemaining counts rows whose shadow is still NULL.
//
// An exact count, deliberately, and only at the end of the backfill: this is the
// statement that decides whether the backfill is complete, and an estimate cannot
// decide that. It is one full scan of an index-ineligible predicate, which is why
// it runs once rather than per chunk.
func (m *Migrator) countRemaining(ctx context.Context) (int64, error) {
	q := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s IS NULL",
		m.plan.QualifiedTable(), pgwire.QuoteIdent(m.plan.ShadowColumnName()))
	res, err := m.conn.Query(ctx, q)
	if err != nil {
		return 0, err
	}
	return res.ScanOneInt64()
}

// throttle computes the next inter-chunk sleep from the lag and latency signals.
//
// Multiplicative increase, multiplicative decrease, both bounded. The asymmetry
// is intentional: the increase factor (2×) is larger than the decrease (÷1.5)
// because overshooting into "too slow" costs time, while overshooting into "too
// fast" costs the production workload its latency budget. When in doubt, be slow.
//
// A signal that ERRORS is treated as pressure, not as zero. An unreachable
// standby is precisely when a runaway backfill is most dangerous, and a throttle
// that reads a failed probe as "lag is fine" accelerates into the incident.
func (m *Migrator) throttle(ctx context.Context, cur, minSleep, maxSleep time.Duration) time.Duration {
	pressure := false

	// The lag signal is READ whenever it is wired, even when TargetLagMS is 0 (no
	// action). Reading-but-not-acting is what lets a run with the throttle disabled
	// still report the lag it allowed to accumulate — the control arm's whole
	// value. Acting on it (treating it as pressure) is gated on a positive target.
	if m.lagFn != nil {
		lag, err := m.lagFn(ctx)
		switch {
		case err != nil:
			if m.plan.Backfill.TargetLagMS > 0 {
				m.logf("throttle: lag probe failed (%v); treating as pressure", err)
				pressure = true
			}
		default:
			if ms := lag.Milliseconds(); ms > m.stats.MaxObservedLag {
				m.stats.MaxObservedLag = ms
			}
			if m.plan.Backfill.TargetLagMS > 0 &&
				lag > time.Duration(m.plan.Backfill.TargetLagMS)*time.Millisecond {
				m.logf("throttle: replication lag %s over target %dms",
					lag.Round(time.Millisecond), m.plan.Backfill.TargetLagMS)
				pressure = true
			}
		}
	}

	if m.latencyFn != nil && m.plan.Backfill.TargetLatencyMS > 0 {
		if p99, ok := m.latencyFn(); ok {
			if p99 > time.Duration(m.plan.Backfill.TargetLatencyMS)*time.Millisecond {
				m.logf("throttle: write p99 %s over target %dms",
					p99.Round(time.Millisecond), m.plan.Backfill.TargetLatencyMS)
				pressure = true
			}
		}
	}

	if pressure {
		next := cur * 2
		if next == 0 {
			next = 10 * time.Millisecond
		}
		if maxSleep > 0 && next > maxSleep {
			next = maxSleep
		}
		return next
	}
	next := cur * 2 / 3
	if next < minSleep {
		next = minSleep
	}
	return next
}
