package migrate

import (
	"context"
	"errors"
	"fmt"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// RollbackResult describes what a rollback did.
type RollbackResult struct {
	From    Phase    `json:"from"`
	To      Phase    `json:"to"`
	Actions []string `json:"actions"`
	// DataLoss is true when the rollback could not restore the pre-migration
	// state — only possible from PhaseContracted, where the old column no longer
	// exists. Reported rather than inferred, because "rollback succeeded" and
	// "rollback succeeded but your original data is gone" must not read the same.
	DataLoss bool `json:"data_loss"`
}

// Rollback returns the schema to its pre-migration state from whatever phase it
// is in.
//
// The rollback story per phase, which is the property the spec asks to be
// demonstrated at every phase:
//
//	expanded    → drop the trigger, drop the shadow column. The application never
//	              read either. Zero risk, zero data consequence.
//	backfilled  → identical to expanded: the shadow column held a copy, and a copy
//	              nobody reads is not data. Dropping it loses nothing.
//	verified    → identical again. Verification changes no data; it only produces
//	              a verdict. So "rollback after verify" is the same operation.
//	cutover     → rename the columns back and restore the forward trigger. This is
//	              the phase where rollback is only free BECAUSE the old column has
//	              been kept current by the reverse trigger. Without that, reverting
//	              would silently discard every write since cutover.
//	contracted  → not possible. The old column is dropped. Reported as such rather
//	              than attempted, since a "rollback" that recreates an empty column
//	              of the right type is worse than an error: the schema looks right
//	              and the data is gone.
//
// The phase is read from the state row, but every action is decided by inspecting
// the catalog. Where the two disagree the catalog wins — a rollback is exactly the
// situation in which the state row is most likely to be stale, because it is run
// after something went wrong.
func (m *Migrator) Rollback(ctx context.Context, confirmed bool) (RollbackResult, error) {
	p := m.plan
	var out RollbackResult

	st, err := LoadState(ctx, m.conn, p.Name)
	switch {
	case errors.Is(err, ErrNoState):
		// No state row. There may still be schema objects from a run that died
		// before its first save, so proceed on catalog evidence with phase none.
		st = State{Name: p.Name, Phase: PhaseNone}
	case err != nil:
		return out, err
	}
	out.From = st.Phase
	out.To = PhaseNone

	if st.Phase == PhaseContracted {
		out.DataLoss = true
		return out, fmt.Errorf("pgshift: cannot roll back from phase %q: contract dropped column %s and its "+
			"data. Recovering the pre-migration values requires a restore. (Recreating an empty column of "+
			"the original type would make the schema look correct with the data gone, which is why this "+
			"is an error rather than a partial rollback)", st.Phase, p.OldColumnName())
	}

	shadow := p.ShadowColumnName()
	old := p.OldColumnName()

	// Detect a cut-over schema from the catalog rather than from the phase: the
	// signature is that the old-column name exists. A process killed between the
	// cutover transaction's COMMIT and its state save has a cut-over schema and a
	// state row saying "verified", and rolling that back as if it were verified
	// would drop the column the application is currently reading.
	_, oldExists, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, old)
	if err != nil {
		return out, err
	}
	_, shadowExists, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, shadow)
	if err != nil {
		return out, err
	}

	if oldExists {
		if st.Phase.Ordinal() < PhaseCutOver.Ordinal() {
			m.logf("rollback: state says %s but column %s exists — the schema is cut over and the state "+
				"row is stale; trusting the catalog", st.Phase, old)
		}
		if !confirmed {
			return out, fmt.Errorf("pgshift: rolling back a cut-over migration renames the application's "+
				"live column %s back to %s. Writes since cutover ARE preserved (the reverse trigger kept "+
				"%s current), but the application will immediately see the pre-migration type. "+
				"Pass --confirm to proceed", p.Column, shadow, old)
		}
		if err := m.rollbackCutover(ctx); err != nil {
			return out, err
		}
		out.Actions = append(out.Actions,
			fmt.Sprintf("renamed %s -> %s and %s -> %s (columns swapped back)", p.Column, shadow, old, p.Column),
			"dropped reverse dual-write trigger",
			"restored forward dual-write trigger")
		// Now in the expanded shape: original column live, shadow present and
		// dual-written. Fall through to drop the shadow.
		shadowExists = true
	}

	// Drop the forward trigger and function if present.
	trgExists, err := TriggerExists(ctx, m.conn, p.Schema, p.Table, p.TriggerName())
	if err != nil {
		return out, err
	}
	if trgExists {
		if err := m.DropDualWrite(ctx); err != nil {
			return out, err
		}
		out.Actions = append(out.Actions, "dropped dual-write trigger "+p.TriggerName())
	}
	fnExists, err := FunctionExists(ctx, m.conn, schemaOr(p.Schema), p.FunctionName())
	if err != nil {
		return out, err
	}
	if fnExists {
		if _, err := m.conn.Exec(ctx, fmt.Sprintf("DROP FUNCTION IF EXISTS %s()",
			pgwire.QuoteQualified(p.Schema, p.FunctionName()))); err != nil {
			return out, err
		}
		out.Actions = append(out.Actions, "dropped dual-write function "+p.FunctionName())
	}

	if shadowExists {
		if err := m.execWithLockRetry(ctx,
			fmt.Sprintf("ALTER TABLE %s DROP COLUMN IF EXISTS %s",
				p.QualifiedTable(), pgwire.QuoteIdent(shadow)),
			"rollback: drop shadow column"); err != nil {
			return out, err
		}
		out.Actions = append(out.Actions, "dropped shadow column "+shadow)
	}

	if err := DeleteState(ctx, m.conn, p.Name); err != nil {
		return out, err
	}
	out.Actions = append(out.Actions, "removed state row")
	return out, nil
}

// rollbackCutover reverses the column swap and restores the forward trigger.
//
// One transaction, same reasoning as the cutover itself: a partial reversal would
// leave the application's column renamed with no trigger keeping the other current.
func (m *Migrator) rollbackCutover(ctx context.Context) error {
	p := m.plan
	shadow := p.ShadowColumnName()
	old := p.OldColumnName()
	fnName := truncIdent("pgshift_rev_" + p.Name)
	trgName := truncIdent("pgshift_revt_" + p.Name)

	fwdFn, err := m.dualWriteFunctionBody()
	if err != nil {
		return err
	}
	fwdTrg := fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT OR UPDATE ON %s
FOR EACH ROW EXECUTE FUNCTION %s()`,
		pgwire.QuoteIdent(p.TriggerName()), p.QualifiedTable(),
		pgwire.QuoteQualified(p.Schema, p.FunctionName()))

	attempts := p.Cutover.MaxAttempts
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := m.conn.Tx(ctx, func(c *pgwire.Conn) error {
			if _, err := c.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", p.Cutover.LockTimeoutMS)); err != nil {
				return err
			}
			if _, err := c.Exec(ctx, fmt.Sprintf("LOCK TABLE %s IN ACCESS EXCLUSIVE MODE",
				p.QualifiedTable())); err != nil {
				return err
			}
			// Reverse trigger goes first: its body names the old column, and
			// renaming that column out from under it inside the same transaction
			// would leave a trigger referencing a name that no longer exists.
			if _, err := c.Exec(ctx, fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s",
				pgwire.QuoteIdent(trgName), p.QualifiedTable())); err != nil {
				return err
			}
			// column (new type, live) -> shadow
			if _, err := c.Exec(ctx, fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s",
				p.QualifiedTable(), pgwire.QuoteIdent(p.Column), pgwire.QuoteIdent(shadow))); err != nil {
				return err
			}
			// old (original type) -> column
			if _, err := c.Exec(ctx, fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s",
				p.QualifiedTable(), pgwire.QuoteIdent(old), pgwire.QuoteIdent(p.Column))); err != nil {
				return err
			}
			// Restore forward dual-write so the shadow stays current — the schema
			// is back in the expanded shape, and expanded means dual-written. A
			// rollback that left the shadow frozen would make a later retry of
			// the cutover unsafe in a way nothing would detect.
			if _, err := c.Exec(ctx, fwdFn); err != nil {
				return err
			}
			if _, err := c.Exec(ctx, fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s",
				pgwire.QuoteIdent(p.TriggerName()), p.QualifiedTable())); err != nil {
				return err
			}
			if _, err := c.Exec(ctx, fwdTrg); err != nil {
				return err
			}
			if _, err := c.Exec(ctx, fmt.Sprintf("DROP FUNCTION IF EXISTS %s()",
				pgwire.QuoteQualified(p.Schema, fnName))); err != nil {
				return err
			}
			return nil
		})
		if err == nil {
			m.logf("rollback: cutover reversed on attempt %d", attempt)
			return nil
		}
		lastErr = err
		if !pgwire.IsRetryable(err) {
			return fmt.Errorf("pgshift: rollback of cutover: %w", err)
		}
		m.observeLockYield()
		m.logf("rollback: attempt %d/%d yielded (%s); retrying", attempt, attempts, pgwire.SQLState(err))
		if err := sleepCtx(ctx, p.Cutover.retrySleep()); err != nil {
			return err
		}
	}
	return fmt.Errorf("pgshift: rollback of cutover failed after %d attempts: %w", attempts, lastErr)
}

// Status describes the live state of a migration, from both sources.
type Status struct {
	Name          string `json:"name"`
	RecordedPhase Phase  `json:"recorded_phase"`
	// ObservedPhase is inferred purely from pg_catalog. It is reported alongside
	// the recorded phase rather than instead of it, because a disagreement is the
	// single most useful diagnostic this tool can give an operator: it means a
	// process died between a schema change and its state save.
	ObservedPhase  Phase  `json:"observed_phase"`
	Agrees         bool   `json:"agrees"`
	ShadowExists   bool   `json:"shadow_exists"`
	OldExists      bool   `json:"old_column_exists"`
	ForwardTrigger string `json:"forward_trigger"`
	ReverseTrigger string `json:"reverse_trigger"`
	NullShadowRows int64  `json:"null_shadow_rows"`
	SourceType     string `json:"source_type"`
	ShadowType     string `json:"shadow_type"`
	Note           string `json:"note,omitempty"`
}

// Status reads the migration's state from the state row and from the catalog, and
// reports both.
func (m *Migrator) Status(ctx context.Context) (Status, error) {
	p := m.plan
	var s Status
	s.Name = p.Name

	st, err := LoadState(ctx, m.conn, p.Name)
	switch {
	case errors.Is(err, ErrNoState):
		s.RecordedPhase = PhaseNone
	case err != nil:
		return s, err
	default:
		s.RecordedPhase = st.Phase
		s.Note = st.Note
	}

	srcCol, srcExists, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, p.Column)
	if err != nil {
		return s, err
	}
	if srcExists {
		s.SourceType = srcCol.Type
	}
	shadowCol, shadowExists, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, p.ShadowColumnName())
	if err != nil {
		return s, err
	}
	s.ShadowExists = shadowExists
	if shadowExists {
		s.ShadowType = shadowCol.Type
	}
	_, s.OldExists, err = InspectColumn(ctx, m.conn, p.Schema, p.Table, p.OldColumnName())
	if err != nil {
		return s, err
	}

	if ok, err := TriggerExists(ctx, m.conn, p.Schema, p.Table, p.TriggerName()); err != nil {
		return s, err
	} else if ok {
		en, err := TriggerEnabled(ctx, m.conn, p.Schema, p.Table, p.TriggerName())
		if err != nil {
			return s, err
		}
		s.ForwardTrigger = fmt.Sprintf("%s (tgenabled=%s)", p.TriggerName(), string(en))
	}
	revTrg := truncIdent("pgshift_revt_" + p.Name)
	if ok, err := TriggerExists(ctx, m.conn, p.Schema, p.Table, revTrg); err != nil {
		return s, err
	} else if ok {
		s.ReverseTrigger = revTrg
	}

	// Inference from the catalog alone.
	switch {
	case s.OldExists:
		s.ObservedPhase = PhaseCutOver
	case shadowExists && s.ForwardTrigger != "":
		// Expanded at least. Distinguishing backfilled from expanded needs the
		// NULL count below; verified is not observable from the catalog at all,
		// since verification leaves no schema trace. That asymmetry is why the
		// recorded phase exists.
		s.ObservedPhase = PhaseExpanded
	case shadowExists:
		s.ObservedPhase = PhaseExpanded
	default:
		s.ObservedPhase = PhaseNone
	}

	if shadowExists {
		q := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s IS NULL",
			p.QualifiedTable(), pgwire.QuoteIdent(p.ShadowColumnName()))
		res, err := m.conn.Query(ctx, q)
		if err != nil {
			return s, err
		}
		s.NullShadowRows, err = res.ScanOneInt64()
		if err != nil {
			return s, err
		}
		if s.ObservedPhase == PhaseExpanded && s.NullShadowRows == 0 {
			s.ObservedPhase = PhaseBackfilled
		}
	}

	// "Agrees" is generous in one direction on purpose: verified and contracted
	// are not distinguishable from the catalog (verification writes nothing, and a
	// contracted table looks like an un-migrated one with the new type), so a
	// recorded phase at or above the observed one is consistent rather than
	// contradictory.
	s.Agrees = s.RecordedPhase.Ordinal() >= s.ObservedPhase.Ordinal()
	return s, nil
}
