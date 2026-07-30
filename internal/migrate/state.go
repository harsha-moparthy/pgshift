package migrate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// stateTable holds migration progress.
//
// It lives in the database being migrated, not in a local file, and that is the
// only defensible choice: the phase of a migration is a fact about the schema,
// and a local file can disagree with the schema. Two operators on two laptops
// with two state files will happily both run expand; a row in the database with
// a unique key cannot be claimed twice.
const stateTable = "pgshift_migrations"

// EnsureState creates the state table if absent.
//
// IF NOT EXISTS rather than a catalog check first, so two migrators racing at
// startup do not both decide to create it. The lock this takes is on a table
// nobody else uses.
func EnsureState(ctx context.Context, c *pgwire.Conn) error {
	ddl := fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %s (
    name            text PRIMARY KEY,
    phase           text NOT NULL,
    schema_name     text NOT NULL,
    table_name      text NOT NULL,
    column_name     text NOT NULL,
    new_type        text NOT NULL,
    shadow_column   text NOT NULL,
    backfill_cursor text,
    rows_backfilled bigint NOT NULL DEFAULT 0,
    note            text,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    -- The phase is constrained in the schema rather than only in Go. A row with
    -- a phase this tool does not understand is unrecoverable by definition: it
    -- cannot know what was done or what to undo. Rejecting the write is the only
    -- point at which that is still fixable.
    CONSTRAINT pgshift_phase_known CHECK (
        phase IN ('none','expanded','backfilled','verified','cutover','contracted')
    )
)`, pgwire.QuoteIdent(stateTable))
	if _, err := c.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("pgshift: creating state table: %w", err)
	}
	return nil
}

// ErrNoState reports that a migration has no recorded state.
var ErrNoState = errors.New("pgshift: no recorded state for this migration")

// LoadState reads the persisted state for name.
func LoadState(ctx context.Context, c *pgwire.Conn, name string) (State, error) {
	q := fmt.Sprintf(`SELECT phase, schema_name, table_name, column_name, new_type, shadow_column,
       coalesce(backfill_cursor,''), rows_backfilled, coalesce(note,''), updated_at
  FROM %s WHERE name = $1`, pgwire.QuoteIdent(stateTable))
	res, err := c.QueryParams(ctx, q, name)
	if err != nil {
		return State{}, err
	}
	if len(res.Rows) == 0 {
		return State{}, ErrNoState
	}
	row := res.Rows[0]
	st := State{
		Name:    name,
		Phase:   Phase(string(row[0])),
		Schema:  string(row[1]),
		Table:   string(row[2]),
		Column:  string(row[3]),
		NewType: string(row[4]),
		Shadow:  string(row[5]),
	}
	st.BackfillKey = string(row[6])
	if _, err := fmt.Sscanf(string(row[7]), "%d", &st.Rows); err != nil {
		return State{}, fmt.Errorf("pgshift: state row has unparseable rows_backfilled %q", row[7])
	}
	st.Note = string(row[8])
	if t, err := time.Parse("2006-01-02 15:04:05.999999-07", string(row[9])); err == nil {
		st.UpdatedAt = t
	}
	// A phase the CHECK constraint permits but this binary does not know cannot
	// happen today; it can after a downgrade. Failing here is what stops an
	// older binary from re-running expand on a cut-over table.
	if !st.Phase.Valid() {
		return State{}, fmt.Errorf("pgshift: recorded phase %q is not known to this binary; "+
			"refusing to act on a migration whose state it cannot interpret", st.Phase)
	}
	return st, nil
}

// SaveState upserts the state row.
//
// The plan's identity fields are written on every save and compared on load
// (see [Migrator.Preflight]) so that a plan file edited between phases — a
// different column, a different target type — is caught rather than applied on
// top of work done for the previous one.
func SaveState(ctx context.Context, c *pgwire.Conn, p *Plan, phase Phase, cursor string, rows int64, note string) error {
	q := fmt.Sprintf(`
INSERT INTO %s (name, phase, schema_name, table_name, column_name, new_type, shadow_column,
                backfill_cursor, rows_backfilled, note, updated_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, now())
ON CONFLICT (name) DO UPDATE SET
    phase = EXCLUDED.phase,
    schema_name = EXCLUDED.schema_name,
    table_name = EXCLUDED.table_name,
    column_name = EXCLUDED.column_name,
    new_type = EXCLUDED.new_type,
    shadow_column = EXCLUDED.shadow_column,
    backfill_cursor = EXCLUDED.backfill_cursor,
    rows_backfilled = EXCLUDED.rows_backfilled,
    note = EXCLUDED.note,
    updated_at = now()`, pgwire.QuoteIdent(stateTable))
	var cur any
	if cursor != "" {
		cur = cursor
	}
	_, err := c.ExecParams(ctx, q, p.Name, string(phase), p.Schema, p.Table, p.Column,
		p.NewType, p.ShadowColumnName(), cur, rows, note)
	if err != nil {
		return fmt.Errorf("pgshift: saving state (phase=%s): %w", phase, err)
	}
	return nil
}

// DeleteState removes the state row, used by a full rollback to PhaseNone.
func DeleteState(ctx context.Context, c *pgwire.Conn, name string) error {
	q := fmt.Sprintf(`DELETE FROM %s WHERE name = $1`, pgwire.QuoteIdent(stateTable))
	_, err := c.ExecParams(ctx, q, name)
	return err
}

// ColumnInfo is what the catalog says about a column.
type ColumnInfo struct {
	Name      string
	Type      string
	NotNull   bool
	Default   string
	HasDflt   bool
	Ordinal   int
	Identity  bool
	Generated bool
}

// InspectColumn reads a column's real definition from pg_catalog.
//
// pg_catalog rather than information_schema throughout this tool. information_schema
// is a portable view that omits Postgres-specific facts that matter here —
// attidentity and attgenerated among them — and a generated column cannot be
// dual-written by a trigger at all. Reading a view that cannot express the
// blocker means discovering it as a runtime error mid-migration.
func InspectColumn(ctx context.Context, c *pgwire.Conn, schema, table, column string) (ColumnInfo, bool, error) {
	q := `
SELECT a.attname,
       format_type(a.atttypid, a.atttypmod),
       a.attnotnull,
       coalesce(pg_get_expr(d.adbin, d.adrelid), ''),
       d.adbin IS NOT NULL,
       a.attnum,
       a.attidentity <> '',
       a.attgenerated <> ''
  FROM pg_attribute a
  JOIN pg_class    cl ON cl.oid = a.attrelid
  JOIN pg_namespace ns ON ns.oid = cl.relnamespace
  LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
 WHERE ns.nspname = $1 AND cl.relname = $2 AND a.attname = $3
   AND a.attnum > 0 AND NOT a.attisdropped`
	res, err := c.QueryParams(ctx, q, schemaOr(schema), table, column)
	if err != nil {
		return ColumnInfo{}, false, err
	}
	if len(res.Rows) == 0 {
		return ColumnInfo{}, false, nil
	}
	r := res.Rows[0]
	ci := ColumnInfo{
		Name:    string(r[0]),
		Type:    string(r[1]),
		NotNull: string(r[2]) == "t",
		Default: string(r[3]),
		HasDflt: string(r[4]) == "t",
	}
	fmt.Sscanf(string(r[5]), "%d", &ci.Ordinal)
	ci.Identity = string(r[6]) == "t"
	ci.Generated = string(r[7]) == "t"
	return ci, true, nil
}

func schemaOr(s string) string {
	if s == "" {
		return "public"
	}
	return s
}

// SchemaOr returns the schema or "public" if empty. Exported for callers (the
// benchmark's independent checkers) that need to name the schema the same way
// this package does — a checker that resolved the default schema differently
// could look in the wrong place and report a clean rollback that was not.
func SchemaOr(s string) string { return schemaOr(s) }

// RevTriggerName returns the reverse dual-write trigger's name for a migration.
// Exported so an independent verifier can assert the trigger is gone after a
// rollback without reconstructing the naming convention (and drifting from it).
func RevTriggerName(migrationName string) string { return truncIdent("pgshift_revt_" + migrationName) }

// IsUniqueNotNull reports whether column is covered by a unique or primary-key
// constraint on its own AND is NOT NULL.
//
// Both halves are required for the chunk key, and both are verified against the
// catalog rather than taken from the config:
//
//   - Not unique: chunk boundaries are computed as key ranges, so a run of
//     duplicate keys spanning a boundary is either processed twice or skipped
//     entirely, depending on whether the range bound is inclusive. Skipped rows
//     are the bad case, and they are invisible — the backfill reports success
//     with a row count that looks plausible.
//   - Nullable: a NULL key sorts and compares in ways that make range predicates
//     exclude it (`key > $1` is never true for NULL), so every row with a NULL
//     key is silently never backfilled.
//
// A single-column index is required, not merely a leading column of a composite
// one: uniqueness of (a, b) says nothing about the uniqueness of a.
func IsUniqueNotNull(ctx context.Context, c *pgwire.Conn, schema, table, column string) (uniq bool, notNull bool, err error) {
	q := `
SELECT EXISTS (
         SELECT 1
           FROM pg_index i
           JOIN pg_class cl ON cl.oid = i.indrelid
           JOIN pg_namespace ns ON ns.oid = cl.relnamespace
           JOIN pg_attribute a ON a.attrelid = cl.oid AND a.attnum = i.indkey[0]
          WHERE ns.nspname = $1 AND cl.relname = $2 AND a.attname = $3
            AND i.indisunique
            AND i.indnkeyatts = 1
            AND i.indisvalid
            AND i.indpred IS NULL
       ),
       coalesce((
         SELECT a.attnotnull FROM pg_attribute a
           JOIN pg_class cl ON cl.oid = a.attrelid
           JOIN pg_namespace ns ON ns.oid = cl.relnamespace
          WHERE ns.nspname = $1 AND cl.relname = $2 AND a.attname = $3
            AND a.attnum > 0 AND NOT a.attisdropped
       ), false)`
	res, err := c.QueryParams(ctx, q, schemaOr(schema), table, column)
	if err != nil {
		return false, false, err
	}
	if len(res.Rows) == 0 {
		return false, false, nil
	}
	return string(res.Rows[0][0]) == "t", string(res.Rows[0][1]) == "t", nil
}

// TriggerExists reports whether a trigger of the given name exists on the table.
//
// Used as the rollback and idempotency check. The state row says what the tool
// believes; this says what is true. Where they disagree the catalog wins, which
// is why every phase gate consults both.
func TriggerExists(ctx context.Context, c *pgwire.Conn, schema, table, trigger string) (bool, error) {
	q := `
SELECT EXISTS (
  SELECT 1 FROM pg_trigger t
    JOIN pg_class cl ON cl.oid = t.tgrelid
    JOIN pg_namespace ns ON ns.oid = cl.relnamespace
   WHERE ns.nspname = $1 AND cl.relname = $2 AND t.tgname = $3 AND NOT t.tgisinternal)`
	res, err := c.QueryParams(ctx, q, schemaOr(schema), table, trigger)
	if err != nil {
		return false, err
	}
	return string(res.Rows[0][0]) == "t", nil
}

// FunctionExists reports whether a function of the given name exists in the
// schema.
func FunctionExists(ctx context.Context, c *pgwire.Conn, schema, fn string) (bool, error) {
	q := `
SELECT EXISTS (
  SELECT 1 FROM pg_proc p JOIN pg_namespace ns ON ns.oid = p.pronamespace
   WHERE ns.nspname = $1 AND p.proname = $2)`
	res, err := c.QueryParams(ctx, q, schemaOr(schema), fn)
	if err != nil {
		return false, err
	}
	return string(res.Rows[0][0]) == "t", nil
}

// TriggerEnabled reports the trigger's tgenabled flag: 'O' origin (normal),
// 'D' disabled, 'R' replica, 'A' always.
//
// Checked separately from existence because a DISABLED dual-write trigger is the
// worst possible state: it exists, so every existence check passes, and it fires
// for nothing, so the shadow column silently stops tracking writes. A migration
// that verified clean an hour ago is then diverged with no error anywhere.
func TriggerEnabled(ctx context.Context, c *pgwire.Conn, schema, table, trigger string) (byte, error) {
	q := `
SELECT t.tgenabled FROM pg_trigger t
  JOIN pg_class cl ON cl.oid = t.tgrelid
  JOIN pg_namespace ns ON ns.oid = cl.relnamespace
 WHERE ns.nspname = $1 AND cl.relname = $2 AND t.tgname = $3 AND NOT t.tgisinternal`
	res, err := c.QueryParams(ctx, q, schemaOr(schema), table, trigger)
	if err != nil {
		return 0, err
	}
	if len(res.Rows) == 0 {
		return 0, fmt.Errorf("pgshift: trigger %s not found on %s.%s", trigger, schemaOr(schema), table)
	}
	v := res.Rows[0][0]
	if len(v) != 1 {
		return 0, fmt.Errorf("pgshift: unexpected tgenabled %q", v)
	}
	return v[0], nil
}
