package main

import (
	"context"
	"fmt"

	"github.com/harsha-moparthy/pgshift/internal/migrate"
	"github.com/harsha-moparthy/pgshift/internal/pgwire"
	"github.com/harsha-moparthy/pgshift/internal/workload"
)

// These functions are the independent judges. None of them calls into the
// migrator's own reporting: each computes a verdict from a fresh SQL query
// against the resulting table, so a bug in the migrator that makes it believe it
// succeeded cannot also make these agree. The rule is that a checker inspects the
// end state — the catalog and the rows — rather than the tool's own transcript of
// what it thinks it did.

// independentEquality checks source == cast(shadow-or-column) for every row via a
// full aggregate, computed here rather than read from the verifier.
//
// It compares the CURRENT source against the CURRENT shadow with the same cast
// the migration used, using IS DISTINCT FROM so NULLs compare correctly. Because
// it runs after the workload has stopped, there is no concurrent mutation to
// reason about — this is the quiet-table ground truth the concurrent verifier is
// judged against.
func independentEquality(ctx context.Context, c *pgwire.Conn, plan migrate.Plan) (equal bool, sourceType string, err error) {
	// Determine the layout: pre-cutover the columns are (source, shadow);
	// post-cutover they are (column=new, old=original). The check adapts so it can
	// run at any phase.
	_, shadowExists, err := migrate.InspectColumn(ctx, c, plan.Schema, plan.Table, plan.ShadowColumnName())
	if err != nil {
		return false, "", err
	}
	_, oldExists, err := migrate.InspectColumn(ctx, c, plan.Schema, plan.Table, plan.OldColumnName())
	if err != nil {
		return false, "", err
	}

	var newCol, origCol string
	switch {
	case oldExists:
		// Cut over: the live column holds the new type, old holds the original.
		newCol = plan.Column
		origCol = plan.OldColumnName()
	case shadowExists:
		newCol = plan.ShadowColumnName()
		origCol = plan.Column
	default:
		return false, "", fmt.Errorf("independentEquality: neither shadow nor old column present on %s.%s",
			migrate.SchemaOr(plan.Schema), plan.Table)
	}

	srcInfo, _, err := migrate.InspectColumn(ctx, c, plan.Schema, plan.Table, origCol)
	if err != nil {
		return false, "", err
	}
	sourceType = srcInfo.Type

	// count rows where new IS DISTINCT FROM cast(orig). Zero means equal.
	q := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s IS DISTINCT FROM %s",
		plan.QualifiedTable(),
		pgwire.QuoteIdent(newCol),
		plan.CastExpr(pgwire.QuoteIdent(origCol)))
	res, err := c.Query(ctx, q)
	if err != nil {
		return false, "", err
	}
	n, err := res.ScanOneInt64()
	if err != nil {
		return false, "", err
	}
	return n == 0, sourceType, nil
}

// columnType returns a column's type as pg_catalog reports it.
func columnType(ctx context.Context, c *pgwire.Conn, schema, table, column string) (string, error) {
	ci, ok, err := migrate.InspectColumn(ctx, c, schema, table, column)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", fmt.Errorf("columnType: %s.%s.%s does not exist", migrate.SchemaOr(schema), table, column)
	}
	return ci.Type, nil
}

// columnFingerprint computes a deterministic checksum of a column's contents,
// ordered by primary key.
//
// md5 of the string-aggregated values. Not a cryptographic requirement — the
// point is a single value that changes if any row's value changes, so a rollback
// that altered the source column by a single row is caught. Ordered by id so the
// aggregate is stable regardless of physical row order, which a rewrite changes.
func columnFingerprint(ctx context.Context, c *pgwire.Conn, schema, table, column string) (string, error) {
	q := fmt.Sprintf(`SELECT md5(string_agg(%s || ':' || coalesce(%s::text,'<null>'), ',' ORDER BY %s)) FROM %s`,
		pgwire.QuoteIdent(keyCol), pgwire.QuoteIdent(column), pgwire.QuoteIdent(keyCol),
		pgwire.QuoteQualified(schema, table))
	res, err := c.Query(ctx, q)
	if err != nil {
		return "", err
	}
	v, _, err := res.ScanOneString()
	return v, err
}

// schemaIsClean asserts that a rollback removed every object the migration
// created, reading the catalog directly.
func schemaIsClean(ctx context.Context, c *pgwire.Conn, plan *migrate.Plan) (bool, string, error) {
	_, shadow, err := migrate.InspectColumn(ctx, c, plan.Schema, plan.Table, plan.ShadowColumnName())
	if err != nil {
		return false, "", err
	}
	if shadow {
		return false, "shadow column still present", nil
	}
	_, old, err := migrate.InspectColumn(ctx, c, plan.Schema, plan.Table, plan.OldColumnName())
	if err != nil {
		return false, "", err
	}
	if old {
		return false, "old column still present", nil
	}
	fwd, err := migrate.TriggerExists(ctx, c, plan.Schema, plan.Table, plan.TriggerName())
	if err != nil {
		return false, "", err
	}
	if fwd {
		return false, "forward dual-write trigger still present", nil
	}
	revTrg := migrate.RevTriggerName(plan.Name)
	rev, err := migrate.TriggerExists(ctx, c, plan.Schema, plan.Table, revTrg)
	if err != nil {
		return false, "", err
	}
	if rev {
		return false, "reverse trigger still present", nil
	}
	fn, err := migrate.FunctionExists(ctx, c, migrate.SchemaOr(plan.Schema), plan.FunctionName())
	if err != nil {
		return false, "", err
	}
	if fn {
		return false, "dual-write function still present", nil
	}
	return true, "no shadow/old columns, no triggers, no function", nil
}

// writeOneRow inserts a row and returns its key.
func writeOneRow(ctx context.Context, c *pgwire.Conn, table string, amount int64) (int64, error) {
	q := fmt.Sprintf("INSERT INTO %s (%s, updated_at) VALUES ($1, now()) RETURNING %s",
		pgwire.QuoteQualified(schema, table), pgwire.QuoteIdent(valCol), pgwire.QuoteIdent(keyCol))
	res, err := c.QueryParams(ctx, q, amount)
	if err != nil {
		return 0, err
	}
	return res.ScanOneInt64()
}

// readRow reads the value column for a key. The second return is whether the row
// exists.
func readRow(ctx context.Context, c *pgwire.Conn, table string, key int64) (int64, bool, error) {
	q := fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1",
		pgwire.QuoteIdent(valCol), pgwire.QuoteQualified(schema, table), pgwire.QuoteIdent(keyCol))
	res, err := c.QueryParams(ctx, q, key)
	if err != nil {
		return 0, false, err
	}
	if len(res.Rows) == 0 {
		return 0, false, nil
	}
	v, err := res.ScanOneInt64()
	return v, true, err
}

// seedViaWorkload seeds a table using the workload package's seeder.
func seedViaWorkload(ctx context.Context, c *pgwire.Conn, table string, n int) error {
	return workload.SeedTable(ctx, c, schema, table, n)
}
