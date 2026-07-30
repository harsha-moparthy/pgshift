package main

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/migrate"
	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// faults is the verification experiment, and it is the load-bearing evidence for
// the whole project's central claim: correct verification under concurrent
// writes, across the replication lag boundary.
//
// It proves two independent things, and needs the induced lag to separate them.
//
// # 1. The re-check verifier catches genuine dual-write defects
//
// Three fault-injected triggers each produce real divergence between source and
// shadow (confirmed by an independent checksum). The re-check verifier must
// report every one as a mismatch. A verifier that certified corrupt data as equal
// is the false negative this whole design exists to prevent.
//
// # 2. The re-check verifier does NOT cry wolf on replication lag
//
// This is the subtle half and the reason for the xmin fence. With the correct
// trigger and replay PAUSED on the standby, the shadow on the replica is
// legitimately behind the source on the primary — the data is perfect, the
// replica is just late. A naive single-pass cross-node verifier reports every
// lagging row as a mismatch: a flood of false positives that would abort a
// healthy migration. The re-check verifier, fencing on xmin, recognises those
// rows as different tuple VERSIONS rather than different VALUES, waits for the
// replica to catch up, and reports zero mismatches.
//
// So the experiment asserts: single-pass reports false positives under induced
// lag where re-check reports none; and re-check catches real corruption where a
// single quiet-table check would too. The gap between those is exactly what the
// xmin machinery buys, measured rather than asserted.
func (r *runner) faults(ctx context.Context) error {
	setup, err := r.connect(ctx, "shiftbench-faults")
	if err != nil {
		return err
	}
	defer setup.Close()
	if err := migrate.EnsureState(ctx, setup); err != nil {
		return err
	}

	replica, err := r.connectReplica(ctx, "shiftbench-faults-replica")
	if err != nil {
		return err
	}
	if replica == nil {
		art := FaultsArtifact{Mode: "faults", Skipped: true,
			SkipReason: "no replica configured (PGSHIFT_REPLICA_PORT); the cross-node verification " +
				"experiment needs a standby to compare against and to induce lag on. " +
				"Bring up the replica with scripts/cluster.sh up."}
		writeJSON(filepath.Join(r.outDir, "faults.json"), art)
		fmt.Println("faults: SKIPPED — no replica configured (reported, not hidden)")
		return nil
	}
	defer replica.Close()

	// A SECOND replica connection, used only to pause and resume replay. It must
	// be separate from the verifier's read connection: pgwire.Conn is not safe for
	// concurrent use, and the background "resume replay after a beat" runs while
	// the verifier is mid-scan on its own connection. Sharing one connection
	// between them would interleave two request/response streams and desynchronise
	// both.
	replicaCtl, err := r.connectReplica(ctx, "shiftbench-faults-replica-ctl")
	if err != nil {
		return err
	}
	defer replicaCtl.Close()
	// Whatever happens, leave replay running for the experiments that follow.
	defer func() { _ = migrate.ResumeReplay(context.WithoutCancel(ctx), replicaCtl) }()

	cases := []struct {
		fault migrate.TriggerFault
		desc  string
	}{
		{migrate.FaultNone, "correct trigger: must verify clean, and must NOT flag lagging rows"},
		{migrate.FaultSkipUpdate, "handles INSERT but not UPDATE: rows updated after backfill diverge"},
		{migrate.FaultLossy, "truncating cast: every backfilled value wrong"},
		{migrate.FaultDropHighKeys, "skips 6/7 of keys: divergence concentrated in a key range"},
	}

	art := FaultsArtifact{Mode: "faults", Rows: r.rows}
	for _, c := range cases {
		fmt.Printf("faults: %s -> %s\n", c.fault, c.desc)
		res, err := r.runFaultCase(ctx, setup, replica, replicaCtl, c.fault)
		if err != nil {
			return fmt.Errorf("fault %s: %w", c.fault, err)
		}
		res.Description = c.desc
		art.Cases = append(art.Cases, res)

		switch c.fault {
		case migrate.FaultNone:
			// The healthy case is where the two verifiers must DISAGREE: under
			// induced lag, single-pass sees false positives and re-check sees
			// none. If single-pass also reported clean, the lag was not actually
			// induced and the anti-false-positive claim is untested.
			if !res.RecheckEqual {
				return fmt.Errorf("fault none: the re-check verifier flagged a correct migration "+
					"(mismatches=%d, unresolved=%d) — it is crying wolf on replication lag, which is the "+
					"exact failure it exists to avoid", res.RecheckMismatches, res.RecheckUnresolved)
			}
			if !res.IndependentEqual {
				return fmt.Errorf("fault none: independent checksum says the correct migration diverged")
			}
			if res.SinglePassMismatches == 0 {
				return fmt.Errorf("fault none: single-pass reported no mismatches, so no replication lag " +
					"was actually present during the pass — the anti-false-positive claim is untested " +
					"(the induced-lag window was too short)")
			}
			fmt.Printf("        re-check: clean. single-pass (no xmin fence): %d FALSE POSITIVES from lag "+
				"-> re-check's %d transient diffs were fenced and resolved\n",
				res.SinglePassMismatches, res.RecheckTransient)
		default:
			if res.IndependentEqual {
				return fmt.Errorf("fault %s: independent checksum says the data is EQUAL, so this fault did "+
					"not actually diverge anything — the experiment is vacuous", c.fault)
			}
			if res.RecheckEqual {
				return fmt.Errorf("fault %s: the re-check verifier MISSED real divergence (a false "+
					"negative — it certified corrupt data as equal)", c.fault)
			}
			fmt.Printf("        re-check verifier caught it: %d confirmed mismatches (same xmin, values "+
				"disagree), %d unresolved\n", res.RecheckMismatches, res.RecheckUnresolved)
		}
	}
	writeJSON(filepath.Join(r.outDir, "faults.json"), art)
	return nil
}

// runFaultCase seeds a fresh table, installs the (possibly broken) trigger,
// backfills, drives the UPDATE path, induces replication lag by pausing replay,
// and then runs both verifiers across the lag boundary.
func (r *runner) runFaultCase(ctx context.Context, primary, replica, replicaCtl *pgwire.Conn, fault migrate.TriggerFault) (FaultCase, error) {
	var fc FaultCase
	fc.Fault = string(fault)
	table := "bench_fault_" + safeName(string(fault))

	nRows := 20_000
	if err := workloadSeed(ctx, primary, table, nRows); err != nil {
		return fc, err
	}

	plan := planFor(table, "fault_"+safeName(string(fault)))
	// More re-check rounds and a longer per-round pause than the default, so the
	// re-check window comfortably outlasts the 400 ms replay-resume delay below —
	// the healthy case must have time to let the replica catch up and converge,
	// rather than hitting the round bound while rows are still legitimately
	// lagging (which would report them as unresolved).
	plan.Verify.MaxRecheckRounds = 40
	plan.Verify.SleepMS = 25
	m := migrate.New(primary, &plan,
		migrate.WithLogger(quietLog), migrate.WithFault(fault), migrate.WithReplica(replica))

	if _, err := m.Preflight(ctx); err != nil {
		return fc, err
	}
	if err := m.Expand(ctx); err != nil {
		return fc, err
	}
	if err := m.Backfill(ctx); err != nil {
		return fc, err
	}
	// Drive the UPDATE path across the table so the trigger's UPDATE branch runs.
	// This is what makes skip_update diverge (backfill filled the shadow; these
	// UPDATEs change the source without the broken trigger following).
	updated, err := burstUpdates(ctx, primary, table, nRows)
	if err != nil {
		return fc, err
	}
	fc.RowsUpdatedAfterBackfill = updated

	// Wait for the replica to catch up to the burst, so the ground-truth checksum
	// and the "no lag" baseline are computed against a converged replica.
	if err := waitReplicaCaughtUp(ctx, primary, replica, 10*time.Second); err != nil {
		return fc, err
	}

	// Independent ground truth: compare primary source against primary shadow (one
	// snapshot, no lag) — this decides whether the data is genuinely diverged,
	// without using either verifier.
	equal, _, err := independentEquality(ctx, primary, plan)
	if err != nil {
		return fc, err
	}
	fc.IndependentEqual = equal

	// --- Single-pass control FIRST, under full induced lag ---
	//
	// Order matters: single-pass never waits for the replica, so it must see the
	// lag at full force. Pause replay on the control connection, mutate every row
	// on the primary, then run single-pass against the frozen replica. Every
	// updated row now differs (primary has the new value, replica the old), and
	// single-pass — with no xmin fence — counts each as a mismatch.
	if err := migrate.PauseReplay(ctx, replicaCtl); err != nil {
		return fc, fmt.Errorf("pause replay: %w", err)
	}
	if _, err := burstUpdates(ctx, primary, table, nRows); err != nil {
		return fc, err
	}
	// A beat so the pause has taken effect and the mutations are on the primary
	// but not yet the (frozen) replica.
	if err := sleep(ctx, 200*time.Millisecond); err != nil {
		return fc, err
	}
	spPlan := plan
	spPlan.Verify.SinglePass = true
	spPlan.Verify.MaxRecheckRounds = 0
	sp := migrate.New(primary, &spPlan,
		migrate.WithLogger(quietLog), migrate.WithFault(fault), migrate.WithReplica(replica))
	spRes, err := sp.Verify(ctx)
	if err != nil {
		return fc, err
	}
	fc.SinglePassEqual = spRes.Equal
	fc.SinglePassMismatches = spRes.Mismatches

	// --- Re-check verifier SECOND, against the same induced lag that then heals ---
	//
	// The replica is still frozen and still behind. The re-check verifier starts
	// under that lag, fences the lagging rows by xmin, and converges as replay
	// resumes. resumeAfter runs on the CONTROL connection (never the verifier's
	// read connection — pgwire.Conn is single-goroutine), modelling lag that is
	// transient rather than permanent.
	resumeAfter(ctx, replicaCtl, 400*time.Millisecond)

	recheck, err := m.Verify(ctx)
	if err != nil {
		return fc, err
	}
	fc.RecheckEqual = recheck.Equal
	fc.RecheckMismatches = recheck.Mismatches
	fc.RecheckUnresolved = recheck.Unresolved
	fc.RecheckTransient = recheck.TransientDiffs

	// Make sure replay is running before the next fault case.
	if err := waitReplicaCaughtUp(ctx, primary, replica, 10*time.Second); err != nil {
		return fc, err
	}
	return fc, nil
}

// waitReplicaCaughtUp blocks until the replica's replay LSN reaches the primary's
// current LSN, or the timeout elapses.
func waitReplicaCaughtUp(ctx context.Context, primary, replica *pgwire.Conn, timeout time.Duration) error {
	deadline := time.Now
	_ = deadline
	end := timeout
	step := 50 * time.Millisecond
	for waited := time.Duration(0); waited < end; waited += step {
		target, err := primary.Query(ctx, "SELECT pg_current_wal_lsn()::text")
		if err != nil {
			return err
		}
		tlsn, _, _ := target.ScanOneString()
		got, err := replica.Query(ctx, "SELECT pg_last_wal_replay_lsn()::text")
		if err != nil {
			return err
		}
		rlsn, _, _ := got.ScanOneString()
		// Compare via the server so LSN arithmetic is correct.
		cmp, err := primary.QueryParams(ctx, "SELECT pg_wal_lsn_diff($1::pg_lsn, $2::pg_lsn) <= 0", tlsn, rlsn)
		if err != nil {
			return err
		}
		caught, _ := cmp.ScanOneBool()
		if caught {
			return nil
		}
		if err := sleep(ctx, step); err != nil {
			return err
		}
	}
	return nil // best effort; the verifier tolerates residual lag by design
}

// resumeAfter resumes replay on the replica after d, in the background, so a
// verify call that starts under induced lag can converge as the replica catches
// up — modelling lag that is transient rather than permanent.
func resumeAfter(ctx context.Context, replica *pgwire.Conn, d time.Duration) {
	go func() {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
		case <-t.C:
			// A dedicated short-lived context: the parent may be mid-verify.
			rc, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			_ = migrate.ResumeReplay(rc, replica)
		}
	}()
}

// burstUpdates issues a single server-side UPDATE over every row, forcing the
// trigger's UPDATE path across the whole table. Returns rows affected.
//
// Server-side rather than through the workload harness because this needs to be
// deterministic and cover every row exactly once: the point is to guarantee that
// the UPDATE path runs on rows the backfill already filled, which is precisely the
// condition skip_update mishandles.
func burstUpdates(ctx context.Context, c *pgwire.Conn, table string, _ int) (int64, error) {
	q := fmt.Sprintf("UPDATE %s SET %s = %s + 1, updated_at = now()",
		pgwire.QuoteQualified(schema, table), pgwire.QuoteIdent(valCol), pgwire.QuoteIdent(valCol))
	res, err := c.Exec(ctx, q)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected, nil
}

// throttle measures the backfill's response to replication lag, against the real
// standby, with the lag deliberately INDUCED.
//
// # Why lag has to be induced
//
// On a workstation the primary and the standby share the same disks and the same
// loopback, so a backfill's WAL replays about as fast as it is generated — the
// natural lag is a couple of milliseconds and never approaches any sane target.
// A throttle experiment that relied on natural lag would report "0 throttle
// sleeps" and prove nothing, and dressing that up as "the throttle kept lag low"
// would be claiming credit for the throttle when the hardware did the work.
//
// So this pauses WAL replay on the standby shortly into the backfill. That is a
// faithful model of the real failure — a standby that has fallen behind because
// its replay cannot keep up with the primary's write rate — and it is
// deterministic, so the throttle's response is measured rather than hoped for.
//
// # The two arms
//
//	throttled    lag signal wired, target 100 ms. Assertion: once replay is
//	             paused and lag climbs past the target, the backfill BACKS OFF —
//	             ThrottleSleeps > 0 and its total sleep time is non-trivial.
//	unthrottled  same induced pause, no lag signal. It ploughs on at full speed,
//	             so it finishes its remaining chunks faster AND lets more lag
//	             accumulate on the standby. This is the arm that shows what the
//	             throttle is preventing.
func (r *runner) throttle(ctx context.Context) error {
	mig, err := r.connect(ctx, "shiftbench-throttle")
	if err != nil {
		return err
	}
	defer mig.Close()
	if err := migrate.EnsureState(ctx, mig); err != nil {
		return err
	}

	probe := migrate.NewLagProbe(mig, false)
	st, err := probe.Status(ctx)
	if err != nil {
		return err
	}
	art := ThrottleArtifact{Mode: "throttle", Rows: r.rows, Standbys: st.Standbys}
	if st.Standbys == 0 {
		art.Skipped = true
		art.SkipReason = "no streaming standby connected; the lag throttle has no signal to measure. " +
			"Bring up the replica (scripts/cluster.sh up) to exercise this experiment."
		writeJSON(filepath.Join(r.outDir, "throttle.json"), art)
		fmt.Println("throttle: SKIPPED — no standby connected (this is reported, not hidden)")
		return nil
	}

	// A control connection to the standby, used only to pause and resume replay.
	replicaCtl, err := r.connectReplica(ctx, "shiftbench-throttle-ctl")
	if err != nil {
		return err
	}
	if replicaCtl == nil {
		art.Skipped = true
		art.SkipReason = "a standby is streaming but PGSHIFT_REPLICA_PORT is not set, so the experiment " +
			"cannot induce lag by pausing its replay. Set PGSHIFT_REPLICA_* to run it."
		writeJSON(filepath.Join(r.outDir, "throttle.json"), art)
		fmt.Println("throttle: SKIPPED — replica connection not configured for replay control")
		return nil
	}
	defer replicaCtl.Close()
	defer func() { _ = migrate.ResumeReplay(context.WithoutCancel(ctx), replicaCtl) }()

	for _, arm := range []struct {
		name      string
		targetLag int
	}{
		{"throttled", 100},
		{"unthrottled", 0},
	} {
		table := "bench_throttle_" + arm.name
		if err := workloadSeed(ctx, mig, table, r.rows); err != nil {
			return err
		}
		plan := planFor(table, "throttle_"+arm.name)
		plan.Backfill.TargetLagMS = arm.targetLag
		plan.Backfill.ChunkSize = 2000
		plan.Backfill.SleepMS = 5
		plan.Backfill.MaxSleepMS = 2000

		// Wire the lag signal in BOTH arms so both MEASURE lag; only the throttled
		// arm has a positive target, so only it ACTS on it. Without the signal the
		// unthrottled arm could not report the lag it lets accumulate, which is the
		// comparison the control exists to make.
		m := migrate.New(mig, &plan,
			migrate.WithLogger(quietLog), migrate.WithLagSignal(probe.Lag))
		if _, err := m.Preflight(ctx); err != nil {
			return err
		}
		if err := m.Expand(ctx); err != nil {
			return err
		}

		// Pause replay ~300 ms into the backfill so lag builds while it runs, then
		// resume ~1.5 s later so it can finish. Running in the background keeps the
		// pause off the backfill's own connection.
		if err := migrate.ResumeReplay(ctx, replicaCtl); err != nil {
			return err
		}
		pauseDone := make(chan struct{})
		go func() {
			defer close(pauseDone)
			if err := sleep(ctx, 300*time.Millisecond); err != nil {
				return
			}
			if err := migrate.PauseReplay(ctx, replicaCtl); err != nil {
				return
			}
			if err := sleep(ctx, 1500*time.Millisecond); err != nil {
				return
			}
			_ = migrate.ResumeReplay(ctx, replicaCtl)
		}()

		start := time.Now()
		if err := m.Backfill(ctx); err != nil {
			return err
		}
		<-pauseDone
		s := m.Stats()
		res := ThrottleArm{
			Name:             arm.name,
			TargetLagMS:      arm.targetLag,
			DurationMS:       time.Since(start).Milliseconds(),
			ThrottleSleeps:   s.ThrottleSleeps,
			ThrottleBackoffs: s.ThrottleBackoffs,
			ThrottleMS:       s.ThrottleMS,
			MaxObservedLag:   s.MaxObservedLag,
			Chunks:           s.ChunksApplied,
			Rows:             s.RowsBackfilled,
		}
		art.Arms = append(art.Arms, res)
		fmt.Printf("throttle[%s]: %d chunks in %dms, %d backoffs (%dms extra), max observed lag %dms\n",
			arm.name, res.Chunks, res.DurationMS, res.ThrottleBackoffs, res.ThrottleMS, res.MaxObservedLag)

		// The assertion that makes this a test: the throttled arm must actually
		// have backed off once lag was induced, or the claim is unsupported.
		if arm.targetLag > 0 && res.ThrottleBackoffs == 0 {
			return fmt.Errorf("throttle: the throttled arm never backed off despite induced replication " +
				"lag — either the pause did not take effect or the lag signal is not being read")
		}
	}
	writeJSON(filepath.Join(r.outDir, "throttle.json"), art)
	return nil
}

func safeName(s string) string {
	if s == "" {
		return "none"
	}
	return s
}

func workloadSeed(ctx context.Context, c *pgwire.Conn, table string, n int) error {
	return seedViaWorkload(ctx, c, table, n)
}
