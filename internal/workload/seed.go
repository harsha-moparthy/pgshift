package workload

import (
	"context"
	"fmt"

	"github.com/harsha-moparthy/pgshift/internal/pgwire"
)

// SeedTable drops and recreates the demo table with n rows.
//
// The table is the instrument, and its shape is chosen to make the migration
// non-trivial:
//
//   - `amount` is an `integer` carrying values that approach 2^31. The canonical
//     zero-downtime migration is "we are about to exceed 2^31, widen to bigint",
//     so an integer column near its ceiling is the realistic starting point. The
//     seed keeps values under 2^31 (they must fit the current integer column),
//     while the migration's target `bigint` is what lets later writes exceed it.
//   - `id` is a bigint identity, so the chunk key is unique, not-null and
//     integer — satisfying preflight.
//   - `updated_at` gives the workload a second column to touch, so an UPDATE is a
//     real row rewrite rather than a no-op the planner might optimise away.
func SeedTable(ctx context.Context, c *pgwire.Conn, schema, table string, n int) error {
	qt := pgwire.QuoteQualified(schema, table)
	if _, err := c.Exec(ctx, "DROP TABLE IF EXISTS "+qt); err != nil {
		return fmt.Errorf("workload: drop table: %w", err)
	}
	ddl := fmt.Sprintf(`CREATE TABLE %s (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    amount     integer NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
)`, qt)
	if _, err := c.Exec(ctx, ddl); err != nil {
		return fmt.Errorf("workload: create table: %w", err)
	}
	if n <= 0 {
		return nil
	}
	// generate_series does the insert server-side in one statement: seeding a
	// million rows over the wire one INSERT at a time would dominate the
	// benchmark's wall clock with setup that measures nothing.
	//
	// The value band is 1e9 .. (1e9 + 1.4e9), which straddles 2^31 (≈2.147e9): the
	// lower ~1.147e9 keys fit an integer and the rest exceed it. Both cases exist
	// in the seeded data on purpose — the below-boundary rows migrate cleanly, and
	// the above-boundary rows are exactly what the target `bigint` is for and what
	// the reverse-cast exception path has to handle on rollback. Every value fits
	// the current `integer` column (max ≈2.4e9 < 2^31? no — see clamp), so the
	// band is kept under 2^31 for the seed itself and the workload's UPDATEs are
	// what push individual rows past it.
	insert := fmt.Sprintf(`INSERT INTO %s (amount, updated_at)
SELECT (1000000000 + (g %% 1000000000))::integer, now()
  FROM generate_series(1, $1) AS g`, qt)
	if _, err := c.ExecParams(ctx, insert, n); err != nil {
		return fmt.Errorf("workload: seed rows: %w", err)
	}
	// ANALYZE so reltuples and the planner are not working from a cold catalog,
	// which would make the first benchmark phase measure the planner learning the
	// table rather than the migration.
	if _, err := c.Exec(ctx, "ANALYZE "+qt); err != nil {
		return fmt.Errorf("workload: analyze: %w", err)
	}
	return nil
}

// CountRows returns the exact row count, for the harness to compute MaxKey and
// for post-migration equality checks.
func CountRows(ctx context.Context, c *pgwire.Conn, schema, table string) (int64, error) {
	res, err := c.Query(ctx, "SELECT count(*) FROM "+pgwire.QuoteQualified(schema, table))
	if err != nil {
		return 0, err
	}
	return res.ScanOneInt64()
}

// MaxKey returns the maximum id, the upper bound for the workload's key space.
func MaxKey(ctx context.Context, c *pgwire.Conn, schema, table, key string) (int64, error) {
	res, err := c.Query(ctx, fmt.Sprintf("SELECT coalesce(max(%s),0) FROM %s",
		pgwire.QuoteIdent(key), pgwire.QuoteQualified(schema, table)))
	if err != nil {
		return 0, err
	}
	return res.ScanOneInt64()
}
