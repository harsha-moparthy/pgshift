package migrate

import (
	"context"
	"fmt"
	"strings"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// TriggerFault injects a deliberate defect into the dual-write trigger.
//
// This exists so the verification phase can be tested against data that is
// genuinely diverged, which is the only way to know the verifier works. A
// verifier is a claim about detecting a condition that must never occur, so on
// correct data it and a broken one produce identical output: "equal". Testing it
// on correct data proves nothing at all.
//
// Each fault is a real bug someone has shipped:
type TriggerFault string

const (
	// FaultNone is the correct trigger.
	FaultNone TriggerFault = ""

	// FaultSkipUpdate handles INSERT but not UPDATE.
	//
	// The most common dual-write bug in the wild, because the INSERT path is what
	// you test by hand: you insert a row, you look at both columns, they match,
	// you ship it. Rows created after expand are correct forever; rows UPDATED
	// after being backfilled diverge silently, and only for the columns someone
	// happened to change.
	FaultSkipUpdate TriggerFault = "skip_update"

	// FaultLossy truncates instead of converting — a numeric widening written as
	// a narrowing.
	//
	// Models the class where the cast expression is wrong rather than the trigger
	// wiring: every row is written, on time, with the wrong value.
	FaultLossy TriggerFault = "lossy"

	// FaultDropHighKeys skips rows above a key threshold.
	//
	// Models a trigger with a WHERE clause that was meant as an optimisation —
	// "only rows in the range we haven't backfilled yet" — computed against a
	// cursor that has since moved. Produces divergence concentrated in one key
	// range, which is what defeats a verifier that samples rather than scans.
	FaultDropHighKeys TriggerFault = "drop_high_keys"
)

// Valid reports whether f is a recognised fault mode.
func (f TriggerFault) Valid() bool {
	switch f {
	case FaultNone, FaultSkipUpdate, FaultLossy, FaultDropHighKeys:
		return true
	}
	return false
}

// Expand creates the shadow column and installs the dual-write trigger.
//
// Ordering inside this function is the whole safety argument, and it is the
// reverse of the intuitive one:
//
//  1. ADD COLUMN with no default and no NOT NULL. In PostgreSQL 11+ this is a
//     catalog-only change — no table rewrite, no long lock. Adding it WITH a
//     volatile default would rewrite every row while holding ACCESS EXCLUSIVE,
//     which is the outage this tool exists to prevent.
//  2. THEN the trigger. Between step 1 and step 2 there is a window in which the
//     column exists and is not being written; rows written in that window have a
//     NULL shadow. That is fine and is why the backfill runs after, covering
//     everything not written by the trigger.
//
// The reverse order is what breaks: a trigger installed before the column exists
// fails every INSERT on the table, which is an immediate production outage caused
// by the migration tool.
func (m *Migrator) Expand(ctx context.Context) error {
	p := m.plan
	shadow := p.ShadowColumnName()

	// Idempotent by catalog inspection, not by state row. A previous run may have
	// added the column and died before saving state; adding it again fails with
	// 42701 and would look like an unrecoverable error to an operator whose
	// migration is in fact fine.
	col, exists, err := InspectColumn(ctx, m.conn, p.Schema, p.Table, shadow)
	if err != nil {
		return err
	}
	if exists {
		m.logf("expand: shadow column %s already exists (%s), reusing", shadow, col.Type)
	} else {
		// The ADD COLUMN itself needs ACCESS EXCLUSIVE, briefly. lock_timeout is
		// already set on this session, so if it cannot get the lock quickly it
		// fails rather than queueing every writer behind itself.
		ddl := fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s",
			p.QualifiedTable(), pgwire.QuoteIdent(shadow), p.NewType)
		if err := m.execWithLockRetry(ctx, ddl, "expand: add shadow column"); err != nil {
			return err
		}
		m.logf("expand: added %s %s (catalog-only, no rewrite)", shadow, p.NewType)
	}

	if err := m.installDualWrite(ctx); err != nil {
		return err
	}
	return SaveState(ctx, m.conn, p, PhaseExpanded, "", 0, "shadow column and dual-write trigger installed")
}

// installDualWrite creates (or replaces) the trigger function and the trigger.
func (m *Migrator) installDualWrite(ctx context.Context) error {
	p := m.plan
	body, err := m.dualWriteFunctionBody()
	if err != nil {
		return err
	}
	if _, err := m.conn.Exec(ctx, body); err != nil {
		return fmt.Errorf("pgshift: creating dual-write function: %w", err)
	}

	// CREATE OR REPLACE does not exist for triggers before PG 14, and this tool
	// supports 13+, so drop-then-create. DROP IF EXISTS makes the pair
	// idempotent. Both statements need ACCESS EXCLUSIVE on the table, and both
	// are catalog-only.
	drop := fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s",
		pgwire.QuoteIdent(p.TriggerName()), p.QualifiedTable())
	if err := m.execWithLockRetry(ctx, drop, "expand: drop stale trigger"); err != nil {
		return err
	}

	// BEFORE INSERT OR UPDATE, and FOR EACH ROW.
	//
	// BEFORE rather than AFTER: a BEFORE trigger modifies NEW in place, so the
	// shadow value is written as part of the same tuple in the same operation —
	// one write, one WAL record. An AFTER trigger would have to issue a second
	// UPDATE of the row it was just called for, which doubles the write volume,
	// doubles the WAL, and re-fires the trigger (needing a guard against
	// recursion that is itself a source of bugs).
	//
	// No WHEN clause. A WHEN clause filtering to rows whose source column changed
	// would be an obvious optimisation and is wrong: an UPDATE that sets the
	// source to the same value it already had still needs the shadow written, in
	// the case where the shadow is NULL because the row predates expand and the
	// backfill has not reached it yet.
	create := fmt.Sprintf(`CREATE TRIGGER %s BEFORE INSERT OR UPDATE ON %s
FOR EACH ROW EXECUTE FUNCTION %s()`,
		pgwire.QuoteIdent(p.TriggerName()), p.QualifiedTable(),
		pgwire.QuoteQualified(p.Schema, p.FunctionName()))
	if err := m.execWithLockRetry(ctx, create, "expand: create dual-write trigger"); err != nil {
		return err
	}

	// Verify what was installed rather than trusting that CREATE succeeded. A
	// trigger can exist and be disabled — see [TriggerEnabled] — and a disabled
	// dual-write trigger is the failure mode that passes every existence check
	// while silently writing nothing.
	en, err := TriggerEnabled(ctx, m.conn, p.Schema, p.Table, p.TriggerName())
	if err != nil {
		return err
	}
	if en != 'O' && en != 'A' {
		return fmt.Errorf("pgshift: dual-write trigger %s is installed but tgenabled=%q; it would fire for "+
			"nothing and the shadow column would silently stop tracking writes", p.TriggerName(), string(en))
	}
	m.logf("expand: dual-write trigger %s installed and enabled", p.TriggerName())
	return nil
}

// dualWriteFunctionBody builds the trigger function's DDL.
//
// The function is written in PL/pgSQL and is deliberately tiny. It runs once per
// affected row on the production write path, so its cost is paid by every INSERT
// and UPDATE on the table for the duration of the migration — that cost is one of
// the numbers this project reports.
func (m *Migrator) dualWriteFunctionBody() (string, error) {
	p := m.plan
	if !m.fault.Valid() {
		return "", fmt.Errorf("pgshift: unknown trigger fault %q", m.fault)
	}

	src := "NEW." + pgwire.QuoteIdent(p.Column)
	shadowRef := "NEW." + pgwire.QuoteIdent(p.ShadowColumnName())
	assign := fmt.Sprintf("%s := %s;", shadowRef, p.CastExpr(src))

	var stmts string
	switch m.fault {
	case FaultNone:
		// SECURITY INVOKER (the default) and an empty search_path are both
		// deliberate. A SECURITY DEFINER trigger function with a mutable
		// search_path is the classic Postgres privilege-escalation shape: any
		// user who can create a function in a schema earlier in the path can
		// have their code run as the definer. Setting search_path to pg_catalog
		// only means the cast in this body resolves to built-in operators and
		// nothing a table owner can shadow.
		stmts = assign
	case FaultSkipUpdate:
		stmts = fmt.Sprintf(`IF TG_OP = 'INSERT' THEN
        %s
    END IF;`, assign)
	case FaultLossy:
		// Deliberately truncating conversion: mod 1000 before the cast, so every
		// value above 999 is written wrong while remaining a plausible number.
		lossy := fmt.Sprintf("(%s %% 1000)", src)
		stmts = fmt.Sprintf("%s := %s;", shadowRef, p.CastExpr(lossy))
	case FaultDropHighKeys:
		stmts = fmt.Sprintf(`IF NEW.%s %% 7 <> 0 THEN
        %s
    END IF;`, pgwire.QuoteIdent(p.PrimaryKey), assign)
	}

	return fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s() RETURNS trigger
LANGUAGE plpgsql
-- Empty (pg_catalog-only) search_path: a trigger function with a mutable
-- search_path can have its operators resolved to a shadowing definition in a
-- schema the caller controls.
SET search_path = pg_catalog
AS $pgshift$
BEGIN
    %s
    RETURN NEW;
END;
$pgshift$`, pgwire.QuoteQualified(p.Schema, p.FunctionName()), stmts), nil
}

// DropDualWrite removes the trigger and its function.
func (m *Migrator) DropDualWrite(ctx context.Context) error {
	p := m.plan
	drop := fmt.Sprintf("DROP TRIGGER IF EXISTS %s ON %s",
		pgwire.QuoteIdent(p.TriggerName()), p.QualifiedTable())
	if err := m.execWithLockRetry(ctx, drop, "drop dual-write trigger"); err != nil {
		return err
	}
	dropFn := fmt.Sprintf("DROP FUNCTION IF EXISTS %s()", pgwire.QuoteQualified(p.Schema, p.FunctionName()))
	if _, err := m.conn.Exec(ctx, dropFn); err != nil {
		return fmt.Errorf("pgshift: dropping dual-write function: %w", err)
	}
	return nil
}

// execWithLockRetry runs DDL, retrying on lock_timeout.
//
// This is the pattern that makes DDL safe on a busy table, and the retry is not
// the interesting part — the FAILING is. With lock_timeout set, a DDL statement
// that cannot immediately acquire ACCESS EXCLUSIVE gives up after the timeout
// instead of queueing. That matters because Postgres lock requests are ordered:
// once the DDL is waiting, every new read and write on the table waits behind it.
// A migration that waits five minutes for its lock has blocked the application
// for five minutes without ever running a statement.
//
// So each attempt blocks writers for at most lock_timeout, and between attempts
// the table is completely free. Sleeping between attempts is what gives whatever
// long transaction is holding the conflicting lock a chance to finish.
func (m *Migrator) execWithLockRetry(ctx context.Context, ddl, what string) error {
	attempts := m.plan.Cutover.MaxAttempts
	if attempts <= 0 {
		attempts = 1
	}
	sleep := m.plan.Cutover.retrySleep()
	var lastErr error
	for i := 1; i <= attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := m.conn.Exec(ctx, ddl)
		if err == nil {
			if i > 1 {
				m.logf("%s: succeeded on attempt %d", what, i)
			}
			return nil
		}
		lastErr = err
		if !pgwire.IsRetryable(err) {
			return fmt.Errorf("pgshift: %s: %w", what, err)
		}
		m.logf("%s: attempt %d/%d yielded (%s), retrying in %s",
			what, i, attempts, pgwire.SQLState(err), sleep)
		m.observeLockYield()
		if err := sleepCtx(ctx, sleep); err != nil {
			return err
		}
	}
	return fmt.Errorf("pgshift: %s: gave up after %d attempts: %w", what, attempts, lastErr)
}

// hasWhereClause is a small guard used by tests to assert the fault modes really
// differ in the generated SQL, so a fault that silently became a no-op would be
// caught rather than reported as "the verifier found nothing".
func hasWhereClause(sql string) bool { return strings.Contains(sql, "IF ") }
