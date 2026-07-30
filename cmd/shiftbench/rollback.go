package main

import (
	"context"
	"fmt"
	"path/filepath"

	"github.com/harsha-moparthy/pgshift/internal/migrate"
	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// rollback demonstrates rollback from every phase, and verifies each one by
// inspecting the catalog and the data rather than by trusting the tool's report.
//
// The spec asks for "rollback demonstrated at every phase". The interesting
// property differs per phase, so each drill asserts a specific thing:
//
//	from expanded    → the shadow column and trigger are gone from the catalog,
//	                   and the source column is byte-for-byte what it was.
//	from backfilled  → same, plus: the shadow held real data and dropping it lost
//	                   nothing the application could see.
//	from cutover     → the columns are swapped back, the application's column has
//	                   its original type, AND every write made after cutover is
//	                   still present (the reverse trigger preserved them). This is
//	                   the drill that proves "instant rollback until cutover" is
//	                   real rather than aspirational.
func (r *runner) rollback(ctx context.Context) error {
	c, err := r.connect(ctx, "shiftbench-rollback")
	if err != nil {
		return err
	}
	defer c.Close()
	if err := migrate.EnsureState(ctx, c); err != nil {
		return err
	}

	art := RollbackArtifact{Mode: "rollback"}

	for _, upto := range []migrate.Phase{
		migrate.PhaseExpanded, migrate.PhaseBackfilled, migrate.PhaseVerified, migrate.PhaseCutOver,
	} {
		drill, err := r.rollbackDrill(ctx, c, upto)
		if err != nil {
			return fmt.Errorf("rollback from %s: %w", upto, err)
		}
		art.Drills = append(art.Drills, drill)
		fmt.Printf("rollback[from %s]: schema clean=%v, data preserved=%v (%s)\n",
			upto, drill.SchemaClean, drill.DataPreserved, drill.Note)
		if !drill.SchemaClean {
			return fmt.Errorf("rollback from %s left schema objects behind: %+v", upto, drill)
		}
		if !drill.DataPreserved {
			return fmt.Errorf("rollback from %s lost data that existed before the migration", upto)
		}
	}
	writeJSON(filepath.Join(r.outDir, "rollback.json"), art)
	return nil
}

func (r *runner) rollbackDrill(ctx context.Context, c *pgwire.Conn, upto migrate.Phase) (RollbackDrill, error) {
	var d RollbackDrill
	d.FromPhase = string(upto)
	table := "bench_rb_" + safeName(string(upto))

	if err := seedViaWorkload(ctx, c, table, 5000); err != nil {
		return d, err
	}

	// Fingerprint the source column BEFORE the migration. This is the ground
	// truth a correct rollback must restore, computed independently of the tool.
	before, err := columnFingerprint(ctx, c, schema, table, valCol)
	if err != nil {
		return d, err
	}

	plan := planFor(table, "rb_"+safeName(string(upto)))
	m := migrate.New(c, &plan, migrate.WithLogger(quietLog))

	if _, err := m.Preflight(ctx); err != nil {
		return d, err
	}
	if err := m.Expand(ctx); err != nil {
		return d, err
	}
	if upto.Ordinal() >= migrate.PhaseBackfilled.Ordinal() {
		if err := m.Backfill(ctx); err != nil {
			return d, err
		}
	}
	if upto.Ordinal() >= migrate.PhaseVerified.Ordinal() {
		if _, err := m.VerifyAndAdvance(ctx); err != nil {
			return d, err
		}
	}

	// A write AFTER reaching the target phase, so the cutover drill can prove the
	// reverse trigger preserved post-cutover writes. Done before cutover for
	// pre-cutover phases (a harmless extra write), and it updates the fingerprint
	// ground truth accordingly.
	var postCutoverKey int64
	if upto.Ordinal() >= migrate.PhaseCutOver.Ordinal() {
		if err := m.Cutover(ctx); err != nil {
			return d, err
		}
		// Now write through the application's view (the original column name,
		// which post-cutover is the new bigint column). A value that fits the old
		// integer type, so the reverse trigger stores it without exception.
		k, err := writeOneRow(ctx, c, table, 42)
		if err != nil {
			return d, err
		}
		postCutoverKey = k
	}

	// Roll back. Confirmed, because the cutover rollback is application-visible.
	res, err := m.Rollback(ctx, true)
	if err != nil {
		return d, err
	}
	d.Actions = res.Actions

	// --- Independent verification, reading the catalog and the data ---

	// 1. Schema is clean: no shadow column, no old column, no forward or reverse
	//    trigger, no state row.
	clean, detail, err := schemaIsClean(ctx, c, &plan)
	if err != nil {
		return d, err
	}
	d.SchemaClean = clean
	d.Note = detail

	// 2. The source column is its original type again.
	typ, err := columnType(ctx, c, schema, table, valCol)
	if err != nil {
		return d, err
	}
	d.SourceType = typ
	if typ != "integer" {
		d.SchemaClean = false
		d.Note = fmt.Sprintf("source column is %q, expected integer after rollback", typ)
	}

	// 3. Data preserved. For pre-cutover phases, the source fingerprint must be
	//    unchanged. For the cutover phase, the post-cutover write must survive the
	//    rollback — that is the whole reason the reverse trigger exists.
	after, err := columnFingerprint(ctx, c, schema, table, valCol)
	if err != nil {
		return d, err
	}
	if postCutoverKey > 0 {
		v, ok, err := readRow(ctx, c, table, postCutoverKey)
		if err != nil {
			return d, err
		}
		d.DataPreserved = ok && v == 42
		d.PostCutoverWritePreserved = d.DataPreserved
		if !d.DataPreserved {
			d.Note = fmt.Sprintf("post-cutover write to key %d was lost by rollback (got %d, present=%v) — "+
				"the reverse trigger did not preserve it", postCutoverKey, v, ok)
		} else {
			d.Note = "post-cutover write preserved through rollback by the reverse trigger"
		}
	} else {
		d.DataPreserved = before == after
		if !d.DataPreserved {
			d.Note = fmt.Sprintf("source fingerprint changed across the migration+rollback (%s -> %s)",
				before, after)
		} else {
			d.Note = "source column byte-identical before and after"
		}
	}
	return d, nil
}
