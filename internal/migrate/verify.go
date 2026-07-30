package migrate

import (
	"context"
	"fmt"
	"math"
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
// same xmin on both nodes. That makes xmin the fence, and the rule is symmetric:
//
//	NO comparison is evidence about the dual-write unless both nodes are showing
//	the SAME tuple version.
//
// Three outcomes follow, and the third is the one that is easy to get wrong:
//
//   - same version, values agree → proven equal. Cleared.
//   - same version, values differ → the replica has replayed the very version the
//     primary is showing and they still disagree. No lag can explain that. A
//     genuine dual-write defect, and the verdict is FINAL — a later round cannot
//     overturn a statement about a version that existed.
//   - different versions → nothing is proven, in EITHER direction. The row is
//     re-checked after the replica catches up.
//
// Applying the fence only to inequality is a false negative, and a likely one. A
// row at v1 reads (source=10, shadow=10); the primary updates it to v2 where a
// broken trigger writes (source=10, shadow=99) — genuinely diverged; the replica
// is still on v1 and reports shadow=10. Compare primary source=10 against replica
// shadow=10 without checking xmin and the row "agrees", is skipped, and
// verification passes on corrupt data. On any low-cardinality column — a status
// enum, a small integer, a boolean — a stale shadow coincides with the current
// source constantly, so this is not a corner case.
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
	//
	// Two variants differing only in > vs >=. The first chunk uses >= so a row
	// whose key is exactly math.MinInt64 is included; every later chunk uses > to
	// advance past the previous chunk's last key. A single `>` form seeded at
	// MinInt64 would silently never compare that row.
	primaryTmpl := `
SELECT t.%[1]s AS k, t.xmin::text AS xmin, (%[2]s)::text AS want, (%[2]s) IS NULL AS want_null
  FROM %[3]s AS t
 WHERE t.%[1]s %[5]s $1
 ORDER BY t.%[1]s
 LIMIT %[4]d`
	primarySQL := fmt.Sprintf(primaryTmpl,
		keyCol, p.CastExpr("t."+pgwire.QuoteIdent(p.Column)), p.QualifiedTable(), p.Verify.ChunkSize, ">")
	primaryFirstSQL := fmt.Sprintf(primaryTmpl,
		keyCol, p.CastExpr("t."+pgwire.QuoteIdent(p.Column)), p.QualifiedTable(), p.Verify.ChunkSize, ">=")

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

	// suspects: rows whose comparison is UNSETTLED (the nodes were on different
	// tuple versions), to be re-checked once the replica catches up.
	suspects := make(map[int64]pRow)
	// confirmed: rows PROVEN diverged (same tuple version on both nodes, values
	// disagree). Held separately because such a verdict is final — re-checking it
	// later is how a proven defect gets accidentally "resolved" by a subsequent
	// write, which is a false negative on data that was corrupt when read.
	confirmed := make(map[int64]pRow)

	// The cursor starts BELOW math.MinInt64's row rather than at it, because the
	// chunk predicate is `key > $1`: starting at MinInt64 would skip a row whose
	// key is exactly MinInt64, and a diverged row there would never be compared.
	// A separate first-chunk flag is cheaper and exact.
	cursor := int64(math.MinInt64)
	firstChunk := true

	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		chunkSQL := primarySQL
		if firstChunk {
			chunkSQL = primaryFirstSQL
		}
		prows, err := m.conn.QueryParams(ctx, chunkSQL, cursor)
		if err != nil {
			return res, fmt.Errorf("pgshift: verify primary chunk at key > %d: %w", cursor, err)
		}
		firstChunk = false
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
		diff, err := m.compareReplicaChunk(ctx, replicaSQL, keys, pByKey, &res, true)
		if err != nil {
			return res, err
		}
		// A first-pass row where the versions MATCHED and the values disagreed is
		// already proven: the same tuple version disagrees on both nodes, which
		// replication lag cannot explain, so no later round can overturn it.
		//
		// An earlier version dropped that verdict here — it copied only s.pRow into
		// suspects and discarded xminMatch — which meant a proven defect was
		// re-litigated in the next round and could be "resolved" by the workload
		// happening to overwrite the row with a correct value. That is a false
		// negative on data that was demonstrably corrupt at the moment it was read.
		for k, s := range diff {
			if s.xminMatch {
				confirmed[k] = s.pRow
				continue
			}
			suspects[k] = s.pRow
		}

		if p.Verify.SleepMS > 0 {
			if err := sleepCtx(ctx, time.Duration(p.Verify.SleepMS)*time.Millisecond); err != nil {
				return res, err
			}
		}
	}

	m.logf("verify: first pass compared %d rows in %d chunks against the replica — "+
		"%d proven diverged, %d unsettled (version skew)",
		res.RowsCompared, res.Chunks, len(confirmed), len(suspects))

	// Control arm: no xmin fence. Every row that did not clear counts as a
	// mismatch, so lagging rows are reported as corruption. This is what a naive
	// cross-node verifier does, and it is the behaviour the experiment measures.
	if p.Verify.SinglePass {
		all := make(map[int64]pRow, len(suspects)+len(confirmed))
		for k, s := range suspects {
			all[k] = s
		}
		for k, s := range confirmed {
			all[k] = s
		}
		res.Mismatches = int64(len(all))
		res.Equal = res.Mismatches == 0
		res.MismatchSamples = m.crossNodeSamples(ctx, replicaSQL, all, 10)
		res.Duration = time.Since(start)
		res.DurationMS = res.Duration.Milliseconds()
		m.stats.VerifyMismatch = res.Mismatches
		return res, nil
	}

	// A first-pass proof is terminal: report it now rather than re-checking it.
	// Continuing to re-check a same-version disagreement is how a proven defect
	// gets "resolved" by a later write, which is a false negative.
	if len(confirmed) > 0 {
		return m.reportMismatches(ctx, replicaSQL, confirmed, &res, start)
	}

	// Re-check rounds for the UNSETTLED rows only. Each round re-reads both nodes:
	// a row now on the same version with agreeing values is cleared, a row on the
	// same version with disagreeing values is proven diverged, and a row still on
	// different versions is carried forward.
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
		roundConfirmed := make(map[int64]pRow)
		diff, err := m.compareReplicaChunk(ctx, replicaSQL, keys, pByKey, &res, false)
		if err != nil {
			return res, err
		}
		deleted := 0
		for k := range suspects {
			// A key the primary no longer returns was deleted between rounds; a
			// migration is not responsible for rows that no longer exist.
			if !present[k] {
				deleted++
				continue
			}
			d, stillDiff := diff[k]
			if !stillDiff {
				continue // cleared: same version on both nodes AND values agree
			}
			if d.xminMatch {
				roundConfirmed[k] = pByKey[k]
			} else {
				next[k] = pByKey[k]
			}
		}
		m.logf("verify: recheck round %d — %d proven diverged, %d deleted, %d still unsettled",
			round, len(roundConfirmed), deleted, len(next))
		if len(roundConfirmed) > 0 {
			return m.reportMismatches(ctx, replicaSQL, roundConfirmed, &res, start)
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

// reportMismatches finalises a failed verification from the PROVEN set only.
//
// Sampling from the proven set rather than from every row that failed to clear is
// the difference between an operator seeing the offending rows and seeing ten
// innocent still-lagging ones. An earlier version sampled the whole suspect map,
// so with 1,000 lagging rows and 1 real defect the report showed the defect with
// about 1% probability — and the sampled rows had differing xmins, contradicting
// the very definition of a mismatch the report claimed to be showing.
func (m *Migrator) reportMismatches(ctx context.Context, replicaSQL string,
	proven map[int64]pRow, res *VerifyResult, start time.Time) (VerifyResult, error) {
	res.Mismatches = int64(len(proven))
	res.Equal = false
	res.MismatchSamples = m.crossNodeSamples(ctx, replicaSQL, proven, 10)
	m.stats.VerifyMismatch = res.Mismatches
	res.Duration = time.Since(start)
	res.DurationMS = res.Duration.Milliseconds()
	return *res, nil
}

// pRow is one primary-side observation: the value the shadow should hold and the
// tuple version (xmin) it was read at.
type pRow struct {
	xminP   string
	want    string
	wantNul bool
}

// diffResult is a row whose comparison did not clear, annotated with whether the
// two nodes were on the same tuple version — which is what distinguishes a
// genuine mismatch from replication lag.
//
// xminMatch true means: same version on both nodes AND the values disagree. That
// is a proven dual-write defect and no later round can invalidate it, because a
// same-version disagreement is a statement about a tuple version that exists.
// sameVersion is kept separately so a caller can tell "unsettled" (different
// versions, nothing proven) from "confirmed".
type diffResult struct {
	pRow
	xminMatch   bool
	sameVersion bool
}

// compareReplicaChunk reads keys from the replica and returns the subset that
// differs from the primary, annotated with whether the xmin matched (which
// distinguishes a genuine mismatch from replication lag).
func (m *Migrator) compareReplicaChunk(ctx context.Context, replicaSQL string, keys []int64,
	pByKey map[int64]pRow, res *VerifyResult, firstPass bool) (map[int64]diffResult, error) {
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
			// Row absent on the replica: either it has not replayed the insert
			// yet, or the row was deleted on the primary between the two reads.
			// Both are unsettled rather than wrong, so it is carried with
			// xminMatch=false; a row deleted on the primary is dropped by the
			// next round's presence check.
			out[k] = diffResult{pRow: ps, xminMatch: false, sameVersion: false}
			continue
		}

		// THE FENCE APPLIES TO EQUALITY TOO, and this is the subtle half.
		//
		// Cross-node mode reads the primary's SOURCE and the replica's SHADOW.
		// Neither a "differs" nor an "agrees" observation is evidence about the
		// dual-write unless both nodes are showing the SAME tuple version —
		// because the two values come from different rows-in-time otherwise.
		//
		// An earlier version returned early on value equality without checking
		// xmin, and that was a false negative with a concrete reproduction: a row
		// at v1 is (source=10, shadow=10); the primary updates it to v2 where a
		// broken trigger writes (source=10, shadow=99) — genuinely diverged; the
		// replica is still on v1 and reports shadow=10. Comparing primary
		// source=10 against replica shadow=10 yields "equal", the row is skipped,
		// and verification passes on corrupt data. It is not a rare shape: on any
		// low-cardinality column (a status enum, a small integer, a boolean) a
		// stale shadow coincides with the current source constantly.
		//
		// So a row is CLEARED only when the versions match and the values agree.
		// Same version + values differ is a confirmed mismatch. Different version
		// is unsettled either way, and is re-checked once the replica catches up.
		sameVersion := ps.xminP == rv.xmin
		equal := (ps.wantNul && rv.nul) || (!ps.wantNul && !rv.nul && ps.want == rv.val)

		if sameVersion && equal {
			continue // proven equal: same tuple version on both nodes, values agree
		}
		if !sameVersion {
			// Unsettled: the nodes are looking at different versions of the row,
			// so nothing is proven. Counted as a transient lag observation only on
			// the first pass (see firstPass) so the metric counts ROWS, not
			// round-observations.
			if firstPass {
				res.TransientDiffs++
				m.stats.VerifyChanged++
			}
			out[k] = diffResult{pRow: ps, xminMatch: false, sameVersion: false}
			continue
		}
		// Same version, values differ: no amount of replication lag explains this.
		out[k] = diffResult{pRow: ps, xminMatch: true, sameVersion: true}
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
