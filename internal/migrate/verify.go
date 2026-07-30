package migrate

import (
	"context"
	"fmt"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// VerifyResult is the outcome of a verification pass.
type VerifyResult struct {
	Equal bool `json:"equal"`
	// Mode records which comparison was used: "cross-node" (primary source vs
	// replica shadow, the subtle path) or "intra-row" (single-node fallback).
	Mode string `json:"mode"`
	// RowsCompared counts rows compared at least once.
	RowsCompared int64 `json:"rows_compared"`
	// Chunks is the number of comparison statements issued against the primary.
	Chunks int64 `json:"chunks"`
	// TransientDiffs counts rows that differed on first read but whose xmin showed
	// the two nodes were looking at different tuple versions — i.e. the replica
	// had not yet replayed a change the primary already had.
	//
	// This is the number that proves the verification ran across a real lag
	// boundary. It is exactly the set a naive single-pass verifier reports as
	// mismatches and re-check-on-change resolves. Zero of them means the replica
	// was fully caught up throughout and the re-check machinery was never
	// exercised — in which case the "correct under concurrent writes" claim is
	// about a condition that did not occur.
	TransientDiffs int64 `json:"transient_diffs"`
	// Rechecks is the number of re-comparison rounds performed.
	Rechecks int64 `json:"recheck_rounds"`
	// Mismatches is the number of rows that differed with the SAME xmin on both
	// nodes — the same tuple version disagreeing, which no amount of replication
	// lag can explain. A genuine dual-write defect. Any non-zero value blocks
	// cutover.
	Mismatches int64 `json:"mismatches"`
	// MismatchSamples are up to 10 offending keys.
	MismatchSamples []MismatchSample `json:"mismatch_samples,omitempty"`
	// Unresolved counts rows still on different versions after MaxRecheckRounds:
	// the replica never caught up within the bound. Neither proven equal nor
	// proven unequal, and reported as its own category.
	Unresolved int64 `json:"unresolved"`
	// SinglePass records whether the xmin fence was disabled — the control arm,
	// which counts every value difference as a mismatch and therefore reports
	// lag as corruption.
	SinglePass bool          `json:"single_pass"`
	Duration   time.Duration `json:"-"`
	DurationMS int64         `json:"duration_ms"`
}

// MismatchSample is one row that failed comparison.
type MismatchSample struct {
	Key          string `json:"key"`
	Source       string `json:"source"`
	Shadow       string `json:"shadow"`
	SourceIsNull bool   `json:"source_is_null"`
	ShadowIsNull bool   `json:"shadow_is_null"`
	XminPrimary  string `json:"xmin_primary"`
	XminReplica  string `json:"xmin_replica,omitempty"`
}

// Verify proves the shadow column equals the cast of the source for every row,
// and does so while the table is being written to.
//
// # The design the spec calls "the subtle part"
//
// Checksum verification is trivial on a quiet table and hard on a live one, and
// the difficulty is not where it first appears. The naive worry is a torn read;
// the real one is comparing two things captured at different instants.
//
// This verifier compares the SOURCE column on the primary against the SHADOW
// column on the streaming REPLICA. That is the operationally correct place to
// verify — pt-table-checksum exists precisely so a migration can be checked
// without adding a full-table scan to the primary's load — and it is where the
// subtlety lives: the replica lags the primary, so a row updated on the primary
// a moment ago has its new value there and its OLD value on the replica, purely
// because of replication delay and not because anything is wrong.
//
// A verifier that compared the two values directly would report that row as a
// mismatch. Do that on every recently-written row of a busy table and the
// verifier cries corruption continuously — which is worse than useless, because
// an alarm that always fires is an alarm that gets silenced, and then a real
// divergence ships behind it.
//
// # The fence: xmin
//
// Each tuple carries `xmin`, the id of the transaction that created its current
// version, and that id is physically replicated — the same row version has the
// same xmin on both nodes. So when the primary's source and the replica's shadow
// disagree, xmin says which case it is:
//
//   - values differ, xmin EQUAL on both nodes → the replica has replayed the very
//     version the primary is showing, and they still disagree. No lag can explain
//     that. It is a genuine dual-write defect. Reported as a mismatch.
//   - values differ, xmin DIFFERENT → the two nodes are looking at different
//     versions of the row; the replica is simply behind. Transient. The row is
//     re-checked in a later round, after the replica has had time to catch up.
//
// The loop repeats until nothing is in doubt or MaxRecheckRounds is hit; rows
// still on different versions at the bound are [VerifyResult.Unresolved], not
// equal — calling them equal would reintroduce the false negative in a new place.
//
// # Single-node fallback
//
// With no replica, there is no lag boundary and nothing to fence: source and
// shadow are read from the same tuple in one snapshot and are internally
// consistent by construction. The verifier compares them intra-row in a single
// pass, which is correct and complete for that topology. The tool says which mode
// it used in [VerifyResult.Mode], so a single-node "verified" is never mistaken
// for the cross-node guarantee.
func (m *Migrator) Verify(ctx context.Context) (VerifyResult, error) {
	if m.replica == nil {
		return m.verifyIntraRow(ctx)
	}
	return m.verifyCrossNode(ctx)
}

// verifyCrossNode is the primary-source vs replica-shadow comparison.
func (m *Migrator) verifyCrossNode(ctx context.Context) (VerifyResult, error) {
	p := m.plan
	start := time.Now()
	res := VerifyResult{Equal: true, Mode: "cross-node", SinglePass: p.Verify.SinglePass}

	keyCol := pgwire.QuoteIdent(p.PrimaryKey)
	shadowCol := pgwire.QuoteIdent(p.ShadowColumnName())

	// Primary chunk: the source cast to the target type, with the row's xmin.
	primarySQL := fmt.Sprintf(`
SELECT t.%[1]s AS k, t.xmin::text AS xmin, (%[2]s)::text AS want, (%[2]s) IS NULL AS want_null
  FROM %[3]s AS t
 WHERE t.%[1]s > $1
 ORDER BY t.%[1]s
 LIMIT %[4]d`,
		keyCol, p.CastExpr("t."+pgwire.QuoteIdent(p.Column)), p.QualifiedTable(), p.Verify.ChunkSize)

	// Replica lookup: the shadow value and xmin for a set of keys.
	replicaSQL := fmt.Sprintf(`
SELECT t.%[1]s AS k, t.xmin::text AS xmin, t.%[2]s::text AS shadow, t.%[2]s IS NULL AS shadow_null
  FROM %[3]s AS t
 WHERE t.%[1]s = ANY($1::bigint[])`,
		keyCol, shadowCol, p.QualifiedTable())

	if m.dryRun {
		m.logf("dry-run: cross-node verify — primary chunk:\n%s\nreplica lookup:\n%s", primarySQL, replicaSQL)
		return res, nil
	}

	// suspects: keys that differed, with the primary's observed value/xmin.
	suspects := make(map[int64]pRow)
	cursor := int64(-9223372036854775808)

	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		prows, err := m.conn.QueryParams(ctx, primarySQL, cursor)
		if err != nil {
			return res, fmt.Errorf("pgshift: verify primary chunk at key > %d: %w", cursor, err)
		}
		if len(prows.Rows) == 0 {
			break
		}
		res.Chunks++
		m.stats.VerifyChunks++

		keys := make([]int64, 0, len(prows.Rows))
		pByKey := make(map[int64]pRow, len(prows.Rows))
		for _, r := range prows.Rows {
			var k int64
			if _, e := fmt.Sscanf(string(r[0]), "%d", &k); e != nil {
				return res, fmt.Errorf("pgshift: verify: unparseable key %q", r[0])
			}
			if k > cursor {
				cursor = k
			}
			res.RowsCompared++
			m.stats.VerifyRows++
			keys = append(keys, k)
			pByKey[k] = pRow{xminP: string(r[1]), want: string(r[2]), wantNul: string(r[3]) == "t"}
		}

		// Read the same keys from the replica and compare.
		diff, err := m.compareReplicaChunk(ctx, replicaSQL, keys, pByKey, &res)
		if err != nil {
			return res, err
		}
		for k, s := range diff {
			suspects[k] = s.pRow
		}

		if p.Verify.SleepMS > 0 {
			if err := sleepCtx(ctx, time.Duration(p.Verify.SleepMS)*time.Millisecond); err != nil {
				return res, err
			}
		}
	}

	m.logf("verify: first pass compared %d rows in %d chunks against the replica, %d differed",
		res.RowsCompared, res.Chunks, len(suspects))

	// Control arm: no xmin fence. Every difference is a mismatch, so lagging rows
	// are reported as corruption. This is what a naive cross-node verifier does.
	if p.Verify.SinglePass {
		samples := make(map[int64]pRow, len(suspects))
		for k, s := range suspects {
			samples[k] = s
		}
		res.Mismatches = int64(len(suspects))
		res.Equal = res.Mismatches == 0
		res.MismatchSamples = m.crossNodeSamples(ctx, replicaSQL, samples, 10)
		res.Duration = time.Since(start)
		res.DurationMS = res.Duration.Milliseconds()
		m.stats.VerifyMismatch = res.Mismatches
		return res, nil
	}

	// Re-check rounds: rows that differed are re-read on both nodes; a row whose
	// xmin now matches (replica caught up) and whose values now agree is resolved,
	// a row whose xmin matches but values still disagree is a confirmed mismatch,
	// and a row still on a different version is carried to the next round.
	rounds := p.Verify.MaxRecheckRounds
	for round := 1; round <= rounds && len(suspects) > 0; round++ {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		res.Rechecks++
		m.stats.VerifyRechecks++
		// Let the replica advance before re-reading; re-reading immediately would
		// re-observe the same stale versions and burn every round on them.
		if err := sleepCtx(ctx, time.Duration(max(p.Verify.SleepMS, 20)*2)*time.Millisecond); err != nil {
			return res, err
		}

		keys := make([]int64, 0, len(suspects))
		for k := range suspects {
			keys = append(keys, k)
		}
		// Re-read the primary for these keys too: the primary may have moved on,
		// so the authoritative "want" and its xmin must be refreshed, not reused.
		reprimary := fmt.Sprintf(`
SELECT t.%[1]s, t.xmin::text, (%[2]s)::text, (%[2]s) IS NULL
  FROM %[3]s AS t WHERE t.%[1]s = ANY($1::bigint[])`,
			keyCol, p.CastExpr("t."+pgwire.QuoteIdent(p.Column)), p.QualifiedTable())
		prows, err := m.conn.QueryParams(ctx, reprimary, int64ArrayLiteral(keys))
		if err != nil {
			return res, fmt.Errorf("pgshift: verify recheck primary round %d: %w", round, err)
		}
		pByKey := make(map[int64]pRow, len(prows.Rows))
		present := make(map[int64]bool, len(prows.Rows))
		for _, r := range prows.Rows {
			var k int64
			fmt.Sscanf(string(r[0]), "%d", &k)
			present[k] = true
			pByKey[k] = pRow{xminP: string(r[1]), want: string(r[2]), wantNul: string(r[3]) == "t"}
		}

		next := make(map[int64]pRow)
		diff, err := m.compareReplicaChunk(ctx, replicaSQL, keys, pByKey, &res)
		if err != nil {
			return res, err
		}
		confirmed := 0
		for k := range suspects {
			// A key the primary no longer returns was deleted between rounds; a
			// migration is not responsible for rows that no longer exist.
			if !present[k] {
				continue
			}
			d, stillDiff := diff[k]
			if !stillDiff {
				continue // resolved: values now agree
			}
			if d.xminMatch {
				confirmed++
			} else {
				next[k] = pByKey[k]
			}
		}
		res.Mismatches = int64(confirmed)
		m.logf("verify: recheck round %d — %d confirmed (same version, values disagree), %d still lagging",
			round, confirmed, len(next))
		if confirmed > 0 {
			samples := make(map[int64]pRow, len(pByKey))
			for k := range suspects {
				samples[k] = pByKey[k]
			}
			res.Equal = false
			res.MismatchSamples = m.crossNodeSamples(ctx, replicaSQL, samples, 10)
			m.stats.VerifyMismatch = res.Mismatches
			res.Duration = time.Since(start)
			res.DurationMS = res.Duration.Milliseconds()
			return res, nil
		}
		suspects = next
	}

	res.Unresolved = int64(len(suspects))
	if res.Unresolved > 0 {
		res.Equal = false
		m.logf("verify: %d rows never converged across %d rounds — the replica did not catch up within the "+
			"bound, so they are neither proven equal nor unequal", res.Unresolved, rounds)
	}
	res.Duration = time.Since(start)
	res.DurationMS = res.Duration.Milliseconds()
	return res, nil
}

// pRow is one primary-side observation: the value the shadow should hold and the
// tuple version (xmin) it was read at.
type pRow struct {
	xminP   string
	want    string
	wantNul bool
}

// diffResult is a row that differed between primary and replica, annotated with
// whether the two nodes were on the same tuple version (xminMatch) — which is
// what distinguishes a genuine mismatch from replication lag.
type diffResult struct {
	pRow
	xminMatch bool
}

// compareReplicaChunk reads keys from the replica and returns the subset that
// differs from the primary, annotated with whether the xmin matched (which
// distinguishes a genuine mismatch from replication lag).
func (m *Migrator) compareReplicaChunk(ctx context.Context, replicaSQL string, keys []int64,
	pByKey map[int64]pRow, res *VerifyResult) (map[int64]diffResult, error) {
	rrows, err := m.replica.QueryParams(ctx, replicaSQL, int64ArrayLiteral(keys))
	if err != nil {
		return nil, fmt.Errorf("pgshift: verify replica lookup: %w", err)
	}
	rByKey := make(map[int64]struct {
		xmin string
		val  string
		nul  bool
	}, len(rrows.Rows))
	for _, r := range rrows.Rows {
		var k int64
		fmt.Sscanf(string(r[0]), "%d", &k)
		rByKey[k] = struct {
			xmin string
			val  string
			nul  bool
		}{string(r[1]), string(r[2]), string(r[3]) == "t"}
	}

	out := make(map[int64]diffResult)
	for k, ps := range pByKey {
		rv, ok := rByKey[k]
		if !ok {
			// Row absent on the replica: it has not replayed the insert yet.
			// Transient lag, re-check.
			res.TransientDiffs++
			m.stats.VerifyChanged++
			out[k] = diffResult{pRow: ps, xminMatch: false}
			continue
		}
		// Compare values with NULL-aware equality.
		equal := (ps.wantNul && rv.nul) || (!ps.wantNul && !rv.nul && ps.want == rv.val)
		if equal {
			continue
		}
		xminMatch := ps.xminP == rv.xmin
		if !xminMatch {
			res.TransientDiffs++
			m.stats.VerifyChanged++
		}
		out[k] = diffResult{pRow: ps, xminMatch: xminMatch}
	}
	return out, nil
}

// crossNodeSamples fetches up to n offending rows for the report, reading the
// replica's current shadow so the operator sees both sides.
func (m *Migrator) crossNodeSamples(ctx context.Context, replicaSQL string,
	suspects map[int64]pRow, n int) []MismatchSample {
	keys := make([]int64, 0, n)
	for k := range suspects {
		keys = append(keys, k)
		if len(keys) >= n {
			break
		}
	}
	if len(keys) == 0 {
		return nil
	}
	rrows, err := m.replica.QueryParams(ctx, replicaSQL, int64ArrayLiteral(keys))
	if err != nil {
		return nil
	}
	shadow := make(map[int64]struct {
		xmin, val string
		nul       bool
	})
	for _, r := range rrows.Rows {
		var k int64
		fmt.Sscanf(string(r[0]), "%d", &k)
		shadow[k] = struct {
			xmin, val string
			nul       bool
		}{string(r[1]), string(r[2]), string(r[3]) == "t"}
	}
	out := make([]MismatchSample, 0, len(keys))
	for _, k := range keys {
		s := suspects[k]
		sh := shadow[k]
		out = append(out, MismatchSample{
			Key:          fmt.Sprint(k),
			Source:       s.want,
			SourceIsNull: s.wantNul,
			Shadow:       sh.val,
			ShadowIsNull: sh.nul,
			XminPrimary:  s.xminP,
			XminReplica:  sh.xmin,
		})
	}
	return out
}

// verifyIntraRow is the single-node comparison: source vs shadow in one snapshot.
//
// Correct and complete for a single-node deployment, where there is no lag
// boundary and the two columns are always internally consistent. No re-check
// machinery, because there is no transient state to re-check — a difference here
// is always a real one.
func (m *Migrator) verifyIntraRow(ctx context.Context) (VerifyResult, error) {
	p := m.plan
	start := time.Now()
	res := VerifyResult{Equal: true, Mode: "intra-row"}

	// IS DISTINCT FROM, never <>. `NULL <> NULL` is NULL, which is not true, so a
	// <> predicate silently drops every row where either side is NULL — including
	// the un-backfilled rows where the shadow is NULL and the source is not. A
	// verifier written with <> reports "no mismatches" on a table full of NULL
	// shadows. IS DISTINCT FROM treats NULL as comparable.
	cmp := fmt.Sprintf("%s IS DISTINCT FROM %s",
		pgwire.QuoteIdent(p.ShadowColumnName()), p.CastExpr("t."+pgwire.QuoteIdent(p.Column)))
	q := fmt.Sprintf("SELECT count(*) FROM %s AS t WHERE %s", p.QualifiedTable(), cmp)

	if m.dryRun {
		m.logf("dry-run: intra-row verify:\n%s", q)
		return res, nil
	}

	total, err := m.conn.Query(ctx, fmt.Sprintf("SELECT count(*) FROM %s", p.QualifiedTable()))
	if err != nil {
		return res, err
	}
	res.RowsCompared, _ = total.ScanOneInt64()

	rows, err := m.conn.Query(ctx, q)
	if err != nil {
		return res, err
	}
	n, err := rows.ScanOneInt64()
	if err != nil {
		return res, err
	}
	res.Chunks = 1
	res.Mismatches = n
	res.Equal = n == 0
	res.Duration = time.Since(start)
	res.DurationMS = res.Duration.Milliseconds()
	m.stats.VerifyChunks = 1
	m.stats.VerifyRows = res.RowsCompared
	m.stats.VerifyMismatch = n
	return res, nil
}

// int64ArrayLiteral renders keys as a Postgres array literal.
//
// Built here rather than bound per key because the re-check reads an arbitrary
// number of keys in one statement, and generating $1..$N would build a different
// statement text every round.
func int64ArrayLiteral(keys []int64) string {
	if len(keys) == 0 {
		return "{}"
	}
	b := make([]byte, 0, len(keys)*8+2)
	b = append(b, '{')
	for i, k := range keys {
		if i > 0 {
			b = append(b, ',')
		}
		b = appendInt(b, k)
	}
	b = append(b, '}')
	return string(b)
}

func appendInt(b []byte, v int64) []byte {
	if v == 0 {
		return append(b, '0')
	}
	neg := v < 0
	var tmp [20]byte
	i := len(tmp)
	// Negate on the unsigned magnitude so math.MinInt64 does not overflow back to
	// itself and render as a positive number.
	u := uint64(v)
	if neg {
		u = uint64(-(v + 1)) + 1
	}
	for u > 0 {
		i--
		tmp[i] = byte('0' + u%10)
		u /= 10
	}
	if neg {
		i--
		tmp[i] = '-'
	}
	return append(b, tmp[i:]...)
}

// VerifyAndAdvance runs verification and records PhaseVerified on success.
//
// The phase is not advanced for a single-pass run, however clean: single-pass is
// the control arm and counts lag as corruption, so its "equal" verdict means only
// "the replica happened to be caught up", which is not the guarantee cutover
// requires.
func (m *Migrator) VerifyAndAdvance(ctx context.Context) (VerifyResult, error) {
	res, err := m.Verify(ctx)
	if err != nil {
		return res, err
	}
	if !res.Equal {
		return res, fmt.Errorf("pgshift: verification failed (%s): %d confirmed mismatches, %d unresolved",
			res.Mode, res.Mismatches, res.Unresolved)
	}
	if res.SinglePass {
		return res, fmt.Errorf("pgshift: verification passed in single-pass mode, which counts replication " +
			"lag as corruption and whose \"equal\" means only that the replica was momentarily caught up; " +
			"refusing to record phase=verified (single_pass is the control arm)")
	}
	if err := SaveState(ctx, m.conn, m.plan, PhaseVerified, "", m.stats.RowsBackfilled,
		fmt.Sprintf("verified %d rows (%s), %d transient lag diffs re-checked",
			res.RowsCompared, res.Mode, res.TransientDiffs)); err != nil {
		return res, err
	}
	return res, nil
}
