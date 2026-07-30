package migrate

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// TestFenceAppliesToEqualityNotJustInequality pins the false negative that an
// earlier version of the cross-node verifier had.
//
// The scenario, which is the one that makes the bug likely rather than exotic:
//
//	v1: (source=10, shadow=10)          — correct; replica replays it
//	    replay is then PAUSED on the replica
//	v2: (source=10, shadow=99)          — genuinely diverged (broken trigger)
//	    the replica is still showing v1, so it reports shadow=10
//
// The verifier compares the primary's source (10) against the replica's shadow
// (10). Without the xmin fence on the EQUALITY path those agree, the row is
// skipped entirely, and verification reports Equal=true on data that is corrupt
// on the primary right now. With the fence, the versions differ, so nothing is
// proven and the row is carried — and once replay resumes the divergence is
// caught with matching xmins.
//
// The stale shadow coinciding with the current source is common on any
// low-cardinality column, which is why this is a regression test and not a note.
func TestFenceAppliesToEqualityNotJustInequality(t *testing.T) {
	ctx := context.Background()
	primary := testConn(t, "pgshift-fence-test")
	defer primary.Close()
	replica := testReplica(t)
	if replica == nil {
		t.Skip("set PGSHIFT_TEST_REPLICA_PORT to run the xmin-fence regression test")
	}
	defer replica.Close()
	// A separate control connection for replay pause/resume: pgwire.Conn is not
	// safe for concurrent use and the verifier reads on `replica`.
	replicaCtl := testReplica(t)
	defer replicaCtl.Close()
	defer func() { _ = ResumeReplay(context.WithoutCancel(ctx), replicaCtl) }()

	if err := EnsureState(ctx, primary); err != nil {
		t.Fatal(err)
	}

	const table = "it_fence"
	qt := pgwire.QuoteIdent(table)
	// Build the table by hand so the shadow column can be set to a diverged value
	// directly — this test is about the VERIFIER, so the divergence is injected
	// rather than produced by a trigger.
	for _, stmt := range []string{
		"DROP TABLE IF EXISTS " + qt,
		fmt.Sprintf(`CREATE TABLE %s (id bigint PRIMARY KEY, amount integer NOT NULL,
			 %s bigint)`, qt, pgwire.QuoteIdent("pgshift_amount_new")),
		fmt.Sprintf("INSERT INTO %s (id, amount, %s) VALUES (1, 10, 10)", qt,
			pgwire.QuoteIdent("pgshift_amount_new")),
	} {
		if _, err := primary.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	// Let the replica replay v1, so both nodes agree at the same version.
	if err := waitCaughtUp(ctx, primary, replica, 5*time.Second); err != nil {
		t.Fatal(err)
	}

	// Freeze the replica, then diverge the row on the primary while keeping the
	// SOURCE value identical. This is the trap: source is unchanged, so the stale
	// replica shadow still equals it.
	if err := PauseReplay(ctx, replicaCtl); err != nil {
		t.Fatalf("pause replay: %v", err)
	}
	if _, err := primary.Exec(ctx, fmt.Sprintf(
		"UPDATE %s SET amount = 10, %s = 99 WHERE id = 1", qt,
		pgwire.QuoteIdent("pgshift_amount_new"))); err != nil {
		t.Fatal(err)
	}

	// Sanity-check the trap is actually set: the primary is diverged, and the
	// replica's shadow still equals the primary's source.
	var pShadow, rShadow int64
	if r, err := primary.Query(ctx, fmt.Sprintf("SELECT %s FROM %s WHERE id=1",
		pgwire.QuoteIdent("pgshift_amount_new"), qt)); err == nil {
		pShadow, _ = r.ScanOneInt64()
	} else {
		t.Fatal(err)
	}
	if r, err := replica.Query(ctx, fmt.Sprintf("SELECT %s FROM %s WHERE id=1",
		pgwire.QuoteIdent("pgshift_amount_new"), qt)); err == nil {
		rShadow, _ = r.ScanOneInt64()
	} else {
		t.Fatal(err)
	}
	if pShadow != 99 {
		t.Fatalf("setup: primary shadow should be the diverged 99, got %d", pShadow)
	}
	if rShadow != 10 {
		t.Fatalf("setup: replica shadow should still be the stale 10 (replay paused), got %d — "+
			"the trap is not set, so this test would pass vacuously", rShadow)
	}

	p := DefaultPlan()
	p.Name = "fence_" + table
	p.Table = table
	p.Column = "amount"
	p.NewType = "bigint"
	p.PrimaryKey = "id"
	// One round, short: the row must NOT be cleared while the versions differ.
	p.Verify.MaxRecheckRounds = 1
	p.Verify.SleepMS = 5
	_ = DeleteState(ctx, primary, p.Name)

	m := New(primary, &p, WithReplica(replica))
	res, err := m.Verify(ctx)
	if err != nil {
		t.Fatalf("verify: %v", err)
	}

	// The assertion. Equal==true here is the bug: it would mean the verifier
	// certified a row that is diverged on the primary, because a stale replica
	// value happened to match the primary's unchanged source.
	if res.Equal {
		t.Errorf("verify reported Equal=true on a row that is diverged on the primary "+
			"(primary shadow=99, source=10; replica shadow=10 at an older xmin). "+
			"The xmin fence is not being applied to the equality path — this is the "+
			"false negative that lets cutover proceed on corrupt data. result=%+v", res)
	}
	// It should be unsettled (versions differ), not a confirmed mismatch yet.
	if res.Unresolved == 0 && res.Mismatches == 0 {
		t.Errorf("expected the row to be either unresolved (version skew) or a confirmed "+
			"mismatch, got neither: %+v", res)
	}
	t.Logf("fenced correctly: equal=%v unresolved=%d mismatches=%d transient=%d",
		res.Equal, res.Unresolved, res.Mismatches, res.TransientDiffs)

	// Now resume replay: once the replica catches up to v2 the xmins match and the
	// divergence must be reported as a CONFIRMED mismatch, not merely unresolved.
	if err := ResumeReplay(ctx, replicaCtl); err != nil {
		t.Fatal(err)
	}
	if err := waitCaughtUp(ctx, primary, replica, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	res2, err := m.Verify(ctx)
	if err != nil {
		t.Fatalf("verify after catch-up: %v", err)
	}
	if res2.Equal {
		t.Errorf("after the replica caught up, the diverged row must be a confirmed mismatch, "+
			"got Equal=true: %+v", res2)
	}
	if res2.Mismatches != 1 {
		t.Errorf("expected exactly 1 confirmed mismatch after catch-up, got %d (%+v)",
			res2.Mismatches, res2)
	}
	// And the sample must be the offending row, with matching xmins — the whole
	// point of sampling from the proven set rather than from every unsettled row.
	if len(res2.MismatchSamples) != 1 {
		t.Fatalf("expected 1 mismatch sample, got %d", len(res2.MismatchSamples))
	}
	s := res2.MismatchSamples[0]
	if s.Key != "1" {
		t.Errorf("sample should be the offending key 1, got %q", s.Key)
	}
	if s.XminPrimary == "" || s.XminPrimary != s.XminReplica {
		t.Errorf("a confirmed mismatch's sample must show the SAME xmin on both nodes "+
			"(that is what makes it confirmed), got primary=%q replica=%q", s.XminPrimary, s.XminReplica)
	}
	t.Logf("confirmed after catch-up: key=%s source=%s shadow=%s xmin=%s",
		s.Key, s.Source, s.Shadow, s.XminPrimary)
}

// waitCaughtUp blocks until the replica's replay LSN reaches the primary's
// current LSN.
func waitCaughtUp(ctx context.Context, primary, replica *pgwire.Conn, timeout time.Duration) error {
	step := 50 * time.Millisecond
	for waited := time.Duration(0); waited < timeout; waited += step {
		tr, err := primary.Query(ctx, "SELECT pg_current_wal_lsn()::text")
		if err != nil {
			return err
		}
		tlsn, _, _ := tr.ScanOneString()
		rr, err := replica.Query(ctx, "SELECT pg_last_wal_replay_lsn()::text")
		if err != nil {
			return err
		}
		rlsn, _, _ := rr.ScanOneString()
		cmp, err := primary.QueryParams(ctx,
			"SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn) <= 0", tlsn, rlsn)
		if err != nil {
			return err
		}
		if ok, _ := cmp.ScanOneBool(); ok {
			return nil
		}
		time.Sleep(step)
	}
	return fmt.Errorf("replica did not catch up within %s", timeout)
}
