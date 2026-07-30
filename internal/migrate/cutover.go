package migrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// Cutover swaps the two columns' names so the application's existing SQL reads
// the new type.
//
// # Why a rename rather than a view or an application deploy
//
// The alternatives are worse in specific ways. A view requires the application to
// read from a different relation, which is an application deploy on the critical
// path of the migration. Switching the application's queries to the shadow column
// requires a deploy too, and a rollback then means another deploy — minutes, not
// milliseconds, at the moment things are going wrong.
//
// A rename is a catalog update. Both names change inside one transaction, so no
// session ever sees a state where the column is missing or duplicated.
//
// # What the lock window really costs
//
// The rename needs ACCESS EXCLUSIVE, which conflicts with everything including
// plain SELECTs. Held for the duration of two catalog updates — microseconds.
//
// The danger is not the hold, it is the WAIT. Postgres lock requests queue in
// order, so the instant this transaction's lock request is queued behind an
// existing long-running transaction, every subsequent query on the table queues
// behind THIS request. A 30-second analytics SELECT therefore turns a microsecond
// rename into 30 seconds of total blockage — and the DDL has not even started.
//
// So the cutover transaction sets lock_timeout to a small value: if the lock is
// not free almost immediately, the attempt aborts, the queue drains, and the tool
// retries later. Writers are blocked for at most lock_timeout per attempt, which
// is the number this project reports as its cutover stall.
func (m *Migrator) Cutover(ctx context.Context) error {
	p := m.plan
	shadow := p.ShadowColumnName()
	old := p.OldColumnName()

	// The pre-flight gate: refuse to cut over a migration that was not verified.
	// Reading the state row rather than trusting the caller's sequence, because
	// "run cutover" is a separate CLI invocation and an operator under pressure
	// skipping verify is exactly the scenario this exists for.
	st, err := LoadState(ctx, m.conn, p.Name)
	if err != nil {
		if errors.Is(err, ErrNoState) {
			return fmt.Errorf("pgshift: no state for migration %q; run expand, backfill and verify first", p.Name)
		}
		return err
	}
	if st.Phase.Ordinal() < PhaseVerified.Ordinal() {
		return fmt.Errorf("pgshift: refusing to cut over from phase %q: the shadow column has not been "+
			"proven equal to the source, so this would point the application at data of unknown "+
			"correctness (run 'pgshift verify' first)", st.Phase)
	}
	if st.Phase.Ordinal() >= PhaseCutOver.Ordinal() {
		m.logf("cutover: already at phase %s, nothing to do", st.Phase)
		return nil
	}

	// Probe the CATALOG before acting, not just the state row.
	//
	// SaveState runs in its own transaction after the swap commits, so a
	// connection drop in that window leaves the schema cut over while the state
	// row still says "verified". Re-running cutover would then attempt the first
	// rename again, hit 42701 duplicate_column (the old-column name already
	// exists), and fail hard and non-retryably — while contract simultaneously
	// refuses because the recorded phase is below cutover. That state is
	// unrecoverable without manual surgery, so the fix is to detect it and simply
	// finish the bookkeeping. Rollback already trusts the catalog over the state
	// row for exactly this reason; cutover must too.
	if _, oldExists, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, old); err != nil {
		return err
	} else if oldExists {
		m.logf("cutover: the catalog already shows a cut-over schema (column %s exists) while the state "+
			"row says %s — a previous run committed the swap and died before saving state. "+
			"Recording phase=cutover rather than re-attempting the rename.", old, st.Phase)
		return SaveState(ctx, m.conn, p, PhaseCutOver, "", m.stats.RowsBackfilled,
			"cut over by an earlier run; state reconciled from the catalog")
	}

	// The rename statements. Three renames, not two: the source column moves out
	// of the way first, because SQL has no atomic swap and a direct
	// shadow -> column rename would collide with the existing name.
	renameSrc := fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s",
		p.QualifiedTable(), pgwire.QuoteIdent(p.Column), pgwire.QuoteIdent(old))
	renameShadow := fmt.Sprintf("ALTER TABLE %s RENAME COLUMN %s TO %s",
		p.QualifiedTable(), pgwire.QuoteIdent(shadow), pgwire.QuoteIdent(p.Column))

	// The reverse dual-write: after cutover, writes arrive against the NEW column
	// (which now bears the original name), and the OLD column must keep receiving
	// them.
	//
	// This is what makes rollback free after cutover. Without it, the old column
	// freezes at cutover time and every write after that is missing from it — so a
	// rollback ten minutes later would revert to data ten minutes stale, silently
	// losing every write in between. With it, both columns are always current and
	// rollback is another rename.
	reverseFn, reverseTrg := p.reverseNames()

	if m.dryRun {
		m.logf("dry-run: cutover would run, inside one transaction with lock_timeout=%dms:\n  %s;\n  %s;\n"+
			"  <install reverse dual-write %s>", p.Cutover.LockTimeoutMS, renameSrc, renameShadow, reverseTrg)
		return nil
	}

	// Create the reverse trigger FUNCTION now, before the lock is ever taken.
	//
	// CREATE OR REPLACE FUNCTION needs no lock on the table, and PL/pgSQL resolves
	// the column names in its body at execution time rather than creation time —
	// so the function can be defined against the post-cutover column layout while
	// that layout does not yet exist. Doing this inside the locked transaction, as
	// an earlier version did, put the compilation of a PL/pgSQL function inside the
	// ACCESS EXCLUSIVE window and inflated the measured hold from a few catalog
	// updates to hundreds of milliseconds. The lock window should contain only the
	// operations that genuinely require it: the renames and the trigger swap.
	if _, err := m.conn.Exec(ctx, reverseFn); err != nil {
		return fmt.Errorf("pgshift: cutover: pre-creating reverse function: %w", err)
	}

	attempts := p.Cutover.MaxAttempts
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		m.stats.CutoverAttempts++

		held, err := m.cutoverTx(ctx, renameSrc, renameShadow, reverseTrg)

		if err == nil {
			m.stats.CutoverLockMS = held.Milliseconds()
			m.logf("cutover: succeeded on attempt %d; ACCESS EXCLUSIVE held %s (lock_timeout=%dms)",
				attempt, held.Round(time.Millisecond), p.Cutover.LockTimeoutMS)
			return SaveState(ctx, m.conn, p, PhaseCutOver, "", m.stats.RowsBackfilled,
				fmt.Sprintf("cut over on attempt %d; old column %s retained and still dual-written",
					attempt, old))
		}
		lastErr = err
		if !pgwire.IsRetryable(err) {
			return fmt.Errorf("pgshift: cutover: %w", err)
		}
		m.observeLockYield()
		m.logf("cutover: attempt %d/%d could not get the lock within %dms (%s) — yielded after %s so "+
			"writers do not queue behind it; retrying",
			attempt, attempts, p.Cutover.LockTimeoutMS, pgwire.SQLState(err), held.Round(time.Millisecond))
		if err := sleepCtx(ctx, p.Cutover.retrySleep()); err != nil {
			return err
		}
	}
	return fmt.Errorf("pgshift: cutover: %d attempts all failed to acquire the lock within %dms: %w",
		attempts, p.Cutover.LockTimeoutMS, lastErr)
}

// cutoverTx performs one attempt: everything that needs the lock, inside a single
// transaction. It returns how long the ACCESS EXCLUSIVE lock was actually HELD —
// measured from after the LOCK statement returns, so the number excludes time
// spent waiting for the lock and reflects only the window during which writers
// were blocked.
//
// The renames and the reverse trigger install go together because a partial
// cutover is unacceptable — renamed columns without the reverse trigger means
// every write after the rename is missing from the old column, which silently
// removes the rollback guarantee at the exact moment it is most likely to be
// needed. Either the whole swap happens or none of it does.
func (m *Migrator) cutoverTx(ctx context.Context, renameSrc, renameShadow, reverseTrg string) (time.Duration, error) {
	p := m.plan
	var held time.Duration

	// SET LOCAL, not SET. LOCAL scopes the value to this transaction, so the
	// session's normal lock_timeout is restored by COMMIT or ROLLBACK without any
	// cleanup code — and a code path that returns early cannot leave the
	// connection with a cutover-tuned timeout that then applies to unrelated
	// statements.
	err := m.conn.Tx(ctx, func(c *pgwire.Conn) error {
		if _, err := c.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", p.Cutover.LockTimeoutMS)); err != nil {
			return err
		}
		// Take the lock explicitly and first, rather than letting the first
		// ALTER take it implicitly. Two ALTERs each acquiring the same lock would
		// mean two chances to time out, the second one after the first rename had
		// already happened — and a transaction that aborts there rolls back
		// correctly, but the retry then finds the schema in a state its
		// idempotency checks have to handle. One explicit acquisition makes the
		// timeout happen at one place, before any change.
		if _, err := c.Exec(ctx, fmt.Sprintf("LOCK TABLE %s IN ACCESS EXCLUSIVE MODE", p.QualifiedTable())); err != nil {
			return err
		}
		// The lock is now held; time everything from here so the reported hold
		// excludes the wait for the lock (which blocks nobody — the queue forms
		// behind the wait, and that is captured as the writers' own latency).
		lockStart := time.Now()
		defer func() { held = time.Since(lockStart) }()

		// Drop the forward trigger before renaming. Its function body references
		// the columns by name, and PL/pgSQL resolves those at execution time — so
		// after the swap the forward trigger would assign the new column's value
		// to itself. Dropping and replacing with the reverse direction inside the
		// same transaction means no window where a write lands in only one column.
		if _, err := c.Exec(ctx, fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s",
			pgwire.QuoteIdent(p.TriggerName()), p.QualifiedTable())); err != nil {
			return err
		}
		if _, err := c.Exec(ctx, renameSrc); err != nil {
			return err
		}
		if _, err := c.Exec(ctx, renameShadow); err != nil {
			return err
		}
		// Only the trigger CREATE here — the function was pre-created outside the
		// lock. CREATE TRIGGER is a catalog insert, microseconds.
		if _, err := c.Exec(ctx, reverseTrg); err != nil {
			return err
		}
		return nil
	})
	return held, err
}

// reverseNames returns the DDL for the post-cutover reverse dual-write trigger.
//
// After the swap, the column bearing the ORIGINAL name holds the NEW type, and
// the old column (pgshift_<col>_old) holds the original type. Writes arrive
// against the original name, so the trigger casts back into the old column.
//
// The cast back can fail where the forward cast cannot — a bigint value above
// 2^31 does not fit an integer — and that failure would reject a production write
// with 22003. So the reverse cast is written to store NULL rather than raise when
// the value does not fit. That is a deliberate, documented trade: the old column
// becomes incomplete for out-of-range values (which is inherent — they do not fit),
// and rolling back after such a write means those rows revert to NULL rather than
// to a wrong number. Failing the write instead would make the migration itself an
// outage for exactly the values it was run to accommodate.
func (p *Plan) reverseNames() (fnDDL, trgDDL string) {
	fnName := truncIdent("pgshift_rev_" + p.Name)
	trgName := truncIdent("pgshift_revt_" + p.Name)
	newRef := "NEW." + pgwire.QuoteIdent(p.Column)          // now the new type
	oldRef := "NEW." + pgwire.QuoteIdent(p.OldColumnName()) // now the original type

	// The assignment relies on PL/pgSQL's assignment coercion: NEW.<old> has the
	// pre-migration type, so assigning a value of the new type to it coerces, and
	// the coercion is what raises when the value does not fit. Writing an explicit
	// ::<oldtype> cast would need the old type's name spelled here, which this
	// function does not know statically — and hard-coding a guess is how a
	// numeric(20,4) migration ends up with a trigger casting to integer.
	fnDDL = fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $pgshift$
BEGIN
    BEGIN
        %s := %s;
    EXCEPTION WHEN numeric_value_out_of_range OR invalid_text_representation
                OR datetime_field_overflow OR string_data_right_truncation THEN
        -- The value does not fit the pre-migration type. Storing NULL keeps the
        -- production write succeeding; raising here would make the migration
        -- reject exactly the values it exists to accommodate.
        %s := NULL;
    END;
    RETURN NEW;
END;
$pgshift$`, pgwire.QuoteQualified(p.Schema, fnName), oldRef, newRef, oldRef)

	trgDDL = fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT OR UPDATE ON %s
FOR EACH ROW EXECUTE FUNCTION %s()`,
		pgwire.QuoteIdent(trgName), p.QualifiedTable(), pgwire.QuoteQualified(p.Schema, fnName))
	return fnDDL, trgDDL
}

// Contract removes the old column and every trigger.
//
// The one irreversible step in the cycle, and the only one that requires explicit
// confirmation. Once the old column is dropped, the pre-migration data is gone:
// rolling back would need a restore, not a rename.
//
// It is also the step with a hidden cost. DROP COLUMN in PostgreSQL does not
// rewrite the table — it marks the attribute dropped in the catalog and leaves the
// data in place — so the disk space is not returned until a VACUUM FULL or a
// pg_repack, which is itself a rewrite under ACCESS EXCLUSIVE. A tool that
// reported "contract complete, space reclaimed" would be wrong about the second
// half, so this one says what it did and what it did not.
func (m *Migrator) Contract(ctx context.Context, confirmed bool) error {
	p := m.plan
	if !confirmed {
		return errors.New("pgshift: contract is irreversible — the pre-migration column and its data are " +
			"dropped, so rollback afterwards requires a restore rather than a rename. " +
			"Pass --confirm to proceed")
	}
	st, err := LoadState(ctx, m.conn, p.Name)
	if err != nil {
		return err
	}
	if st.Phase.Ordinal() < PhaseCutOver.Ordinal() {
		return fmt.Errorf("pgshift: refusing to contract from phase %q; contract drops the original column, "+
			"which before cutover is the column the application is still reading", st.Phase)
	}

	old := p.OldColumnName()
	_, exists, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, old)
	if err != nil {
		return err
	}

	fnName := truncIdent("pgshift_rev_" + p.Name)
	trgName := truncIdent("pgshift_revt_" + p.Name)

	if m.dryRun {
		m.logf("dry-run: contract would drop trigger %s, function %s, and column %s", trgName, fnName, old)
		return nil
	}

	// Trigger first, then column. The reverse trigger's body references the old
	// column, and dropping the column first leaves a trigger whose function fails
	// on every write — an outage caused by the cleanup step.
	if err := m.execWithLockRetry(ctx,
		fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s", pgwire.QuoteIdent(trgName), p.QualifiedTable()),
		"contract: drop reverse trigger"); err != nil {
		return err
	}
	if _, err := m.conn.Exec(ctx, fmt.Sprintf("DROP FUNCTION IF EXISTS %s()",
		pgwire.QuoteQualified(p.Schema, fnName))); err != nil {
		return err
	}
	if err := m.DropDualWrite(ctx); err != nil {
		return err
	}
	if exists {
		if err := m.execWithLockRetry(ctx,
			fmt.Sprintf("ALTER TABLE %s DROP COLUMN %s", p.QualifiedTable(), pgwire.QuoteIdent(old)),
			"contract: drop old column"); err != nil {
			return err
		}
		m.logf("contract: dropped column %s (catalog-only — the on-disk space is not returned until a "+
			"VACUUM FULL or pg_repack, which is itself a rewrite under ACCESS EXCLUSIVE)", old)
	}
	return SaveState(ctx, m.conn, p, PhaseContracted, "", m.stats.RowsBackfilled,
		"contracted; old column dropped (space reclaimed only by a later table rewrite)")
}
