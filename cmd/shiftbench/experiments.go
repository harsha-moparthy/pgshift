package main

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/migrate"
	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// control runs the naive migration: a single ALTER TABLE ... TYPE bigint while
// the workload writes.
//
// This is the baseline arm, and its job is to make the treated arm's claim
// meaningful by showing what the alternative costs. `ALTER TABLE ... ALTER COLUMN
// ... TYPE` takes ACCESS EXCLUSIVE and REWRITES the entire table under it — every
// concurrent writer blocks for the whole rewrite. The MaxGap here is the write
// stall the tool exists to eliminate.
//
// The arm is deliberately not handicapped: it runs the fastest naive form there
// is (a plain TYPE change with an implicit cast), on the same table, under the
// same workload, from the same starting state. A manufactured-worse baseline
// would make the comparison worthless.
func (r *runner) control(ctx context.Context) error {
	const table = "bench_control"
	h, stop, err := r.startWorkload(ctx, table)
	if err != nil {
		return err
	}
	defer stop()

	mig, err := r.connect(ctx, "shiftbench-control")
	if err != nil {
		return err
	}
	defer mig.Close()

	h.SetPhase("before")
	if err := sleep(ctx, 1500*time.Millisecond); err != nil {
		return err
	}

	h.SetPhase("naive_alter")
	fmt.Println("control: running naive ALTER TABLE ... TYPE bigint (rewrites the table under ACCESS EXCLUSIVE)")
	alterStart := time.Now()
	// No lock_timeout on this connection's DDL: the naive migration has no
	// yielding behaviour to demonstrate, and adding a timeout would make it
	// abort rather than exhibit the stall that is the entire point of the arm.
	// This is what a developer types when they have not thought about locks.
	_, alterErr := mig.Exec(ctx, fmt.Sprintf(
		"ALTER TABLE %s ALTER COLUMN %s TYPE bigint",
		pgwire.QuoteQualified(schema, table), pgwire.QuoteIdent(valCol)))
	alterDur := time.Since(alterStart)
	if alterErr != nil {
		return fmt.Errorf("control: ALTER failed: %w", alterErr)
	}
	fmt.Printf("control: ALTER completed in %s\n", alterDur.Round(time.Millisecond))

	h.SetPhase("after")
	if err := sleep(ctx, 1500*time.Millisecond); err != nil {
		return err
	}
	stop()

	byPhase, overall := h.Report()
	art := ControlArtifact{
		Mode:    "control",
		Rows:    r.rows,
		Workers: r.workers,
		RPS:     r.rps,
		AlterMS: alterDur.Milliseconds(),
		Phases:  byPhase,
		Overall: overall,
		Description: "naive ALTER TABLE ... TYPE bigint under sustained writes; the table is rewritten " +
			"under ACCESS EXCLUSIVE and every writer blocks for the rewrite",
	}
	if p, ok := byPhase["naive_alter"]; ok {
		art.StallMS = p.Overall.MaxGapMS
		fmt.Printf("control: write stall during ALTER (max gap between commits) = %.0f ms\n", art.StallMS)
	}
	writeJSON(filepath.Join(r.outDir, "control.json"), art)
	return nil
}

// treated runs the full expand/backfill/verify/cutover cycle under the identical
// workload, and is the headline claim: the same schema change with a bounded p99
// and no write stall.
func (r *runner) treated(ctx context.Context) error {
	const table = "bench_treated"
	h, stop, err := r.startWorkload(ctx, table)
	if err != nil {
		return err
	}
	defer stop()

	mig, err := r.connect(ctx, "shiftbench-treated")
	if err != nil {
		return err
	}
	defer mig.Close()
	if err := migrate.EnsureState(ctx, mig); err != nil {
		return err
	}

	replica, err := r.connectReplica(ctx, "shiftbench-treated-replica")
	if err != nil {
		return err
	}
	if replica != nil {
		defer replica.Close()
	}

	plan := planFor(table, "treated_amount")
	probe := migrate.NewLagProbe(mig, false)
	opts := []migrate.Option{
		migrate.WithLogger(quietLog),
		migrate.WithLagSignal(probe.Lag),
		migrate.WithLatencySignal(h.P99),
	}
	if replica != nil {
		opts = append(opts, migrate.WithReplica(replica))
	}
	m := migrate.New(mig, &plan, opts...)

	h.SetPhase("before")
	if err := sleep(ctx, 1500*time.Millisecond); err != nil {
		return err
	}

	if _, err := m.Preflight(ctx); err != nil {
		return err
	}

	h.SetPhase("expand")
	fmt.Println("treated: expand (add shadow column + dual-write trigger)")
	if err := m.Expand(ctx); err != nil {
		return err
	}

	h.SetPhase("backfill")
	fmt.Println("treated: backfill (throttled batches)")
	if err := m.Backfill(ctx); err != nil {
		return err
	}

	h.SetPhase("verify")
	fmt.Println("treated: verify (re-check-on-change under concurrent writes)")
	vres, err := m.VerifyAndAdvance(ctx)
	if err != nil {
		return fmt.Errorf("treated: verify: %w", err)
	}
	fmt.Printf("treated: verified %d rows, %d changed mid-compare and were re-checked, %d mismatches\n",
		vres.RowsCompared, vres.TransientDiffs, vres.Mismatches)

	h.SetPhase("cutover")
	fmt.Println("treated: cutover (rename under bounded lock_timeout)")
	if err := m.Cutover(ctx); err != nil {
		return err
	}

	h.SetPhase("after")
	if err := sleep(ctx, 1500*time.Millisecond); err != nil {
		return err
	}
	stop()

	// Independent verdict: does the migrated column actually equal the source, by
	// a checksum computed here rather than by trusting the verifier's report? And
	// is the type actually bigint in the catalog?
	check, err := r.connect(ctx, "shiftbench-check")
	if err != nil {
		return err
	}
	defer check.Close()
	equal, srcType, err := independentEquality(ctx, check, plan)
	if err != nil {
		return err
	}
	newType, err := columnType(ctx, check, schema, table, valCol)
	if err != nil {
		return err
	}

	byPhase, overall := h.Report()
	st := m.Stats()
	art := TreatedArtifact{
		Mode:             "treated",
		Rows:             r.rows,
		Workers:          r.workers,
		RPS:              r.rps,
		Phases:           byPhase,
		Overall:          overall,
		Stats:            st,
		Verify:           vres,
		IndependentEqual: equal,
		FinalColumnType:  newType,
		SourceTypeBefore: srcType,
		CutoverLockMS:    st.CutoverLockMS,
	}
	// The stall claim: the worst gap between consecutive commits during cutover,
	// which is the phase with the only application-visible lock.
	if p, ok := byPhase["cutover"]; ok {
		art.CutoverStallMS = p.Overall.MaxGapMS
	}
	writeJSON(filepath.Join(r.outDir, "treated.json"), art)
	fmt.Printf("treated: final column type = %s, independent checksum equal = %v, cutover lock held = %dms\n",
		newType, equal, st.CutoverLockMS)
	if !equal {
		return fmt.Errorf("treated: INDEPENDENT equality check FAILED — the migrated column does not " +
			"match the source; the tool's own verify passing here would be a false negative")
	}
	if newType != "bigint" {
		return fmt.Errorf("treated: final column type is %q, expected bigint", newType)
	}
	return nil
}

func planFor(table, name string) migrate.Plan {
	p := migrate.DefaultPlan()
	p.Name = name
	p.Schema = schema
	p.Table = table
	p.Column = valCol
	p.NewType = "bigint"
	p.PrimaryKey = keyCol
	p.Backfill.TargetLagMS = 500
	p.Backfill.TargetLatencyMS = 20
	p.Cutover.LockTimeoutMS = 200
	return p
}

func quietLog(format string, args ...any) {
	// Phase progress is verbose; the benchmark prints its own milestones. Errors
	// still surface as returned values, so silence here loses nothing but noise.
}
